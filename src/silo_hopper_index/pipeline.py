"""End-to-end orchestrator connecting all eight silo hopper indexing subpackages."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from .clog_abort_revoker.contracts import RevocationDecision
from .clog_abort_revoker.service import ClogAbortRevokerService, aggregate_non_overlapping_minutes, validate_half_open_slot
from .hopper_delta_intake.contracts import IntakeBatchSummary
from .hopper_delta_intake.service import HopperDeltaIntakeService
from .hopper_epoch_vault.contracts import ConfigPropagationReport, EpochPointerState, StaleEpochConflictError
from .hopper_epoch_vault.service import HopperEpochVaultService, compute_policy_config_hash
from .hopper_quality_eval.contracts import EvalWorkloadReport, QueryJudgmentSpec
from .hopper_quality_eval.service import HopperQualityEvalService
from .moisture_slot_idx.contracts import MoistureIndexPolicy
from .moisture_slot_idx.service import MoistureSlotIndexService
from .silo_index_ledger.contracts import LedgerExportReceipt
from .silo_index_ledger.service import SiloIndexLedgerService
from .silo_load_scorer.contracts import LoadCandidateSample, ScorerPolicy
from .silo_load_scorer.service import SiloLoadScorerService
from .spout_berth_search.contracts import BerthSearchQuery, BerthSearchResult, RRFSearchConfig
from .spout_berth_search.service import SpoutBerthSearchService
from .wal_engine import WalStorageEngine


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


class SiloDispatchPipeline:
    """Coordinated dispatch indexing, search, scoring, rollback, and audit pipeline."""

    def __init__(
        self,
        db_path: Optional[str | Path] = None,
        policy_path: Optional[str | Path] = None,
        seed_path: Optional[str | Path] = None,
    ) -> None:
        root = _project_root()
        resolved_db = Path(db_path or os.environ.get("SILO_DB_PATH", "/tmp/silo_hopper_index.sqlite3"))
        resolved_policy = Path(policy_path or os.environ.get("SILO_POLICY_PATH", root / "configs/silo_policy.json"))
        resolved_seed = Path(seed_path or os.environ.get("SILO_SEED_PATH", root / "configs/hopper_seed.json"))

        self._policy_dict: Dict[str, Any] = json.loads(resolved_policy.read_text(encoding="utf-8"))
        self._seed_dict: Dict[str, Any] = json.loads(resolved_seed.read_text(encoding="utf-8"))
        self._config_hash = compute_policy_config_hash(self._policy_dict)
        self._policy_version = str(self._policy_dict.get("policy_version", "1.0"))

        self.wal = WalStorageEngine(resolved_db)
        self.intake = HopperDeltaIntakeService(alias_groups=self._policy_dict.get("grade_alias_groups"))
        self.moisture_idx = MoistureSlotIndexService(
            MoistureIndexPolicy.from_policy_dict(self._policy_dict, self._config_hash)
        )
        rb_cfg = self._policy_dict.get("rollback", {})
        self.revoker = ClogAbortRevokerService(
            auto_rollback_critical_count=int(rb_cfg.get("auto_rollback_critical_count", 1)),
            auto_rollback_major_count=int(rb_cfg.get("auto_rollback_major_count", 2)),
        )
        self.searcher = SpoutBerthSearchService(
            RRFSearchConfig.from_policy_dict(self._policy_dict, self._config_hash)
        )
        self.scorer = SiloLoadScorerService(
            ScorerPolicy.from_policy_dict(self._policy_dict, self._config_hash)
        )
        self.ledger = SiloIndexLedgerService(self.wal, active_config_hash=self._config_hash)
        self.vault = HopperEpochVaultService(
            self.wal,
            moisture_index=self.moisture_idx,
            search_service=self.searcher,
            ledger_service=self.ledger,
        )
        self.evaluator = HopperQualityEvalService()

        self._bootstrap_from_seed()

    def _bootstrap_from_seed(self) -> None:
        baseline_rows = self._seed_dict.get("baseline_telemetry_samples", [])
        self.scorer.fit_baseline(baseline_rows)
        hoppers = self._seed_dict.get("hoppers", [])
        self.moisture_idx.seed_hoppers(hoppers, epoch_id=1)
        self.vault.bootstrap_epoch_one(
            config_hash=self._config_hash,
            policy_version=self._policy_version,
            doc_count=len(hoppers),
        )

    @property
    def config_hash(self) -> str:
        """Return active policy configuration digest."""
        return self._config_hash

    def active_pointer(self) -> EpochPointerState:
        """Return current epoch pointer state."""
        ptr = self.vault.current_pointer()
        assert ptr is not None
        return ptr

    def ingest_and_stage(
        self,
        raw_events: Iterable[Mapping[str, Any]],
        auto_commit: bool = True,
    ) -> dict[str, Any]:
        """Ingest delta stream, build incremental inverted segment, and optionally commit epoch."""
        summary: IntakeBatchSummary = self.intake.ingest_batch(raw_events)
        ptr = self.active_pointer()
        digest_payload = ",".join(r.content_digest for r in summary.accepted) or "no-accepted-deltas"
        upstream_digest = hashlib.sha256(digest_payload.encode("utf-8")).hexdigest()[:16]

        staged = self.vault.stage_epoch(
            parent_epoch_id=ptr.active_epoch_id,
            config_hash=self._config_hash,
            policy_version=self._policy_version,
            upstream_digest=upstream_digest,
            doc_count=len(summary.accepted),
            note=f"Ingested {len(summary.accepted)} accepted deltas",
        )
        self.moisture_idx.apply_deltas(summary.accepted, epoch_id=staged.epoch_id)

        committed_ptr: Optional[EpochPointerState] = None
        if auto_commit:
            committed_ptr, _ = self.vault.commit_epoch(
                target_epoch_id=staged.epoch_id,
                expected_version=ptr.version_seq,
            )
            self.searcher.clear_cache()

        return {
            "intake": summary.to_dict(),
            "staged_epoch": staged.to_dict(),
            "pointer": (committed_ptr or ptr).to_dict(),
        }

    def apply_clog_aborts(
        self,
        abort_events: Iterable[Mapping[str, Any]],
        auto_rollback: bool = True,
    ) -> dict[str, Any]:
        """Register clog/baghouse abort tombstones and optionally roll back active epoch."""
        ptr = self.active_pointer()
        decision: RevocationDecision = self.revoker.register_abort_events(
            abort_events, current_epoch=ptr.active_epoch_id
        )
        self.searcher.clear_cache()

        if decision.applied_tombstones:
            self.ledger.record_voucher(
                voucher_type="CLOG_ABORT_REVOKE",
                epoch_id=ptr.active_epoch_id,
                from_epoch_id=ptr.active_epoch_id,
                config_hash=self._config_hash,
                version_seq=ptr.version_seq,
                payload=decision.to_dict(),
            )

        rolled_back_ptr: Optional[EpochPointerState] = None
        if auto_rollback and decision.rollback_recommended and ptr.previous_epoch_id > 0:
            rolled_back_ptr, _ = self.vault.rollback_epoch(
                expected_version=ptr.version_seq,
                reason=decision.rollback_reason,
            )
            self.revoker.clear_epoch_tombstones(ptr.active_epoch_id)

        return {
            "revocation": decision.to_dict(),
            "rolled_back": rolled_back_ptr is not None,
            "pointer": (rolled_back_ptr or self.active_pointer()).to_dict(),
        }

    def update_policy(self, updated_policy: Mapping[str, Any]) -> dict[str, Any]:
        """Apply updated policy thresholds, propagate config_hash invalidation, and rebuild active epoch."""
        old_hash = self._config_hash
        self._policy_dict = dict(updated_policy)
        self._config_hash = compute_policy_config_hash(self._policy_dict)
        self._policy_version = str(self._policy_dict.get("policy_version", self._policy_version))
        ptr = self.active_pointer()

        prop: ConfigPropagationReport = self.vault.propagate_config_hash(
            old_config_hash=old_hash,
            new_config_hash=self._config_hash,
            epoch_id=ptr.active_epoch_id,
            policy_dict=self._policy_dict,
        )
        self.scorer.update_policy(ScorerPolicy.from_policy_dict(self._policy_dict, self._config_hash))
        rebuilt_seg = self.moisture_idx.rebuild_epoch_from_current(ptr.active_epoch_id)
        return {
            "propagation": prop.to_dict(),
            "rebuilt_segment_id": rebuilt_seg.segment_id,
            "rebuilt_doc_count": len(rebuilt_seg.docs),
        }

    def search_and_score(
        self,
        query_dict: Mapping[str, Any],
        truck_probe: Optional[Mapping[str, Any]] = None,
    ) -> dict[str, Any]:
        """Execute RRF search on active epoch and batch-invariant load scoring."""
        ptr = self.active_pointer()
        raw_grade = str(query_dict.get("cement_grade_raw", query_dict.get("canonical_grade", "PO42.5")))
        canonical_grade = self.intake.alias_dsu.canonical(raw_grade)
        query = BerthSearchQuery(
            query_id=str(query_dict.get("query_id", "Q-LIVE")),
            canonical_grade=canonical_grade,
            preferred_berth=str(query_dict.get("preferred_berth", "NORTH-1")).upper(),
            min_tph=float(query_dict.get("min_tph", 120.0)),
            max_moisture_pct=float(query_dict.get("max_moisture_pct", 0.65)),
            window_start=int(query_dict.get("window_start", 480)),
            window_end=int(query_dict.get("window_end", 540)),
            top_k=int(query_dict.get("top_k", 5)),
        )
        lookup = self.moisture_idx.lookup_epoch(ptr.active_epoch_id)
        search_res: BerthSearchResult = self.searcher.search(query, lookup, self.revoker)

        samples: List[LoadCandidateSample] = []
        for hit in search_res.hits:
            doc = lookup.docs[hit.hopper_id]
            samples.append(
                LoadCandidateSample(
                    sample_id=f"{query.query_id}:{hit.hopper_id}",
                    hopper_id=hit.hopper_id,
                    discharge_tph=doc.discharge_tph,
                    moisture_pct=doc.moisture_pct if doc.moisture_pct is not None else 0.5,
                    dew_margin_c=doc.dew_margin_c if doc.dew_margin_c is not None else 4.0,
                    baghouse_dp_kpa=doc.baghouse_dp_kpa,
                    silo_head_m=doc.silo_head_m,
                )
            )
        if truck_probe is not None:
            samples.append(LoadCandidateSample.from_mapping(truck_probe))

        score_cards = self.scorer.score_batch(samples)
        return {
            "search": search_res.to_dict(),
            "score_cards": [card.to_dict() for card in score_cards],
        }

    def evaluate_queries(self, query_items: Sequence[Mapping[str, Any]], k: int = 5) -> EvalWorkloadReport:
        """Run retrieval on query workload and compute Recall@K, MRR, and NDCG@K."""
        ptr = self.active_pointer()
        lookup = self.moisture_idx.lookup_epoch(ptr.active_epoch_id)
        specs: List[QueryJudgmentSpec] = []
        for item in query_items:
            raw_grade = str(item.get("cement_grade_raw", "PO42.5"))
            q = BerthSearchQuery(
                query_id=str(item.get("query_id", "Q-EVAL")),
                canonical_grade=self.intake.alias_dsu.canonical(raw_grade),
                preferred_berth=str(item.get("preferred_berth", "NORTH-1")).upper(),
                min_tph=float(item.get("min_tph", 120.0)),
                max_moisture_pct=float(item.get("max_moisture_pct", 0.65)),
                window_start=int(item.get("window_start", 480)),
                window_end=int(item.get("window_end", 540)),
                top_k=k,
            )
            res = self.searcher.search(q, lookup, self.revoker)
            relevant = frozenset(str(h).upper() for h in item.get("relevant_hoppers", ()))
            specs.append(
                QueryJudgmentSpec(
                    query_id=q.query_id,
                    ranked_hopper_ids=tuple(h.hopper_id for h in res.hits),
                    relevant_hopper_ids=relevant,
                    k=k,
                )
            )
        return self.evaluator.evaluate_workload(specs)

    def export_ledger(self, target_path: str | Path) -> LedgerExportReceipt:
        """Atomically export ledger vouchers to target_path via os.replace."""
        return self.ledger.export_json_atomic(target_path)

    def run_demo(self, export_dir: str | Path = "/tmp/silo_demo") -> dict[str, Any]:
        """Run standard healthy bulk cement silo indexing, search, scoring, and export demo."""
        root = _project_root()
        deltas = json.loads((root / "sample_data/hopper_schedule_deltas.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((root / "sample_data/dispatch_search_queries.json").read_text(encoding="utf-8"))

        intake_res = self.ingest_and_stage(deltas["events"], auto_commit=True)
        search_res = self.search_and_score(
            queries_doc["queries"][0],
            truck_probe=queries_doc["truck_probes"][0],
        )
        eval_res = self.evaluate_queries(queries_doc["queries"], k=5)
        export_path = Path(export_dir) / "demo_ledger_vouchers.json"
        receipt = self.export_ledger(export_path)
        return {
            "mode": "demo",
            "wal_journal_mode": self.wal.journal_mode(),
            "intake_summary": intake_res["intake"],
            "active_pointer": intake_res["pointer"],
            "search_and_score": search_res,
            "quality_eval": eval_res.to_dict(),
            "ledger_export": receipt.to_dict(),
        }

    def run_degraded(self, export_dir: str | Path = "/tmp/silo_degraded") -> dict[str, Any]:
        """Run dirty-data and failure-recovery scenario verifying all boundary guards."""
        root = _project_root()
        deltas = json.loads((root / "sample_data/hopper_schedule_deltas.json").read_text(encoding="utf-8"))
        aborts = json.loads((root / "sample_data/clog_abort_events.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((root / "sample_data/dispatch_search_queries.json").read_text(encoding="utf-8"))

        intake_res = self.ingest_and_stage(deltas["events"], auto_commit=True)
        epoch_before_abort = self.active_pointer().active_epoch_id
        abort_res = self.apply_clog_aborts(aborts["abort_events"], auto_rollback=True)
        epoch_after_rollback = self.active_pointer().active_epoch_id

        # Simulate stale optimistic lock rejection
        stale_rejected = False
        try:
            self.vault.commit_epoch(target_epoch_id=epoch_before_abort, expected_version=1)
        except StaleEpochConflictError:
            stale_rejected = True

        # Score OOD abnormal truck telemetry
        ood_card = self.scorer.score_single(LoadCandidateSample.from_mapping(queries_doc["truck_probes"][1]))

        # Trigger policy config_hash propagation invalidation
        tweaked_policy = dict(self._policy_dict)
        tweaked_policy["moisture_thresholds"] = dict(self._policy_dict["moisture_thresholds"])
        tweaked_policy["moisture_thresholds"]["dry_seal_max_pct"] = 0.30
        prop_res = self.update_policy(tweaked_policy)

        # Adjacent half-open window check
        adj_mins = aggregate_non_overlapping_minutes(
            [validate_half_open_slot(480, 540), validate_half_open_slot(540, 600)]
        )

        eval_res = self.evaluate_queries(queries_doc["queries"], k=5)
        receipt = self.export_ledger(Path(export_dir) / "degraded_ledger_vouchers.json")
        return {
            "mode": "degraded",
            "epoch_before_abort": epoch_before_abort,
            "epoch_after_rollback": epoch_after_rollback,
            "rolled_back": abort_res["rolled_back"],
            "stale_optimistic_lock_rejected": stale_rejected,
            "sentinel_missing_count": intake_res["intake"]["sentinel_missing_count"],
            "duplicate_count": intake_res["intake"]["duplicate_count"],
            "ood_truck_rejected": ood_card.is_ood_rejected,
            "ood_reason": ood_card.rejection_reason,
            "adjacent_half_open_minutes": adj_mins,
            "config_propagation": prop_res["propagation"],
            "quality_eval": eval_res.to_dict(),
            "ledger_export": receipt.to_dict(),
        }
