"""End-to-end orchestrator connecting all eight silo hopper indexing subpackages."""

from __future__ import annotations

import hashlib
import json
import os
import uuid
from pathlib import Path
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence

from .clog_abort_revoker.contracts import RevocationDecision
from .clog_abort_revoker.service import ClogAbortRevokerService, aggregate_non_overlapping_minutes, validate_half_open_slot
from .dispatch_receipt.contracts import (
    DECISION_BLOCKED_ROLLED_BACK,
    DECISION_NO_IMPACT,
    DECISION_RECOMPUTE_RANKING_CONFIG,
    DECISION_RECOMPUTE_TIER_CHANGE,
    RECEIPT_SUPERSEDED,
    SOURCE_ONLINE_SEARCH,
    SOURCE_RESCHEDULE,
    SOURCE_RULE_UPDATE_RECOMPUTE,
    STAGE_PUBLISHED,
    STAGE_TRIAL,
    TRIAL_BLOCKED_ROLLED_BACK,
    TRIAL_NEEDS_RECOMPUTE,
    PolicyTrialImpactReport,
    RecoveryCheck,
    RecoveryReport,
    ShiftHandoverReport,
    TrialImpactDecision,
    TrialEpochRolledBackError,
)
from .dispatch_receipt.service import DispatchReceiptService
from .hopper_delta_intake.contracts import IntakeBatchSummary, HopperDeltaRecord
from .hopper_delta_intake.service import HopperDeltaIntakeService
from .hopper_epoch_vault.contracts import ConfigPropagationReport, EpochPointerState, StaleEpochConflictError
from .hopper_epoch_vault.service import HopperEpochVaultService, compute_policy_config_hash
from .hopper_quality_eval.contracts import EvalWorkloadReport, QueryJudgmentSpec
from .hopper_quality_eval.service import HopperQualityEvalService
from .moisture_slot_idx.contracts import MoistureIndexPolicy
from .moisture_slot_idx.service import MoistureSlotIndexService, classify_moisture_tier
from .silo_index_ledger.contracts import LedgerExportReceipt
from .silo_index_ledger.service import SiloIndexLedgerService
from .silo_load_scorer.contracts import LoadCandidateSample, ScorerPolicy
from .silo_load_scorer.service import SiloLoadScorerService
from .spout_berth_search.contracts import BerthSearchQuery, BerthSearchResult, RRFSearchConfig
from .spout_berth_search.service import SpoutBerthSearchService
from .wal_engine import WalStorageEngine


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _utc_now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def merge_policy_patch(current: Mapping[str, Any], patch: Mapping[str, Any]) -> Dict[str, Any]:
    """Merge a partial policy update into the active policy dict (nested section merge).

    A top-level ``policy`` key is treated as a full replacement document; otherwise
    known nested sections (``moisture_thresholds``, ``rrf``, ``flow_buckets_tph``,
    ``scorer``, ``rollback``) are merged key-by-key while scalar fields override.
    """
    if "policy" in patch and isinstance(patch["policy"], Mapping):
        return dict(patch["policy"])
    merged: Dict[str, Any] = dict(current)
    for key, value in patch.items():
        if key in {"moisture_thresholds", "rrf", "flow_buckets_tph", "scorer", "rollback"} and isinstance(
            value, Mapping
        ) and isinstance(merged.get(key), Mapping):
            section = dict(merged[key])
            section.update(dict(value))
            merged[key] = section
        else:
            merged[key] = value
    return merged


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
        self.receipts = DispatchReceiptService(self.wal)
        self.evaluator = HopperQualityEvalService()

        self._restore_persisted_policy()
        self._bootstrap_from_seed()
        self._replay_durable_journals()

    def _restore_persisted_policy(self) -> None:
        """Prefer the last runtime-applied moisture-rule generation after a restart.

        The policy file is the bootstrap default; API/CLI rule updates are durably
        recorded in ``policy_state`` so a recovered process ranks published schedules
        with exactly the rule generation that produced the pre-outage receipts.
        """
        persisted = self.receipts.load_policy_state()
        if persisted is None:
            return
        policy_dict, policy_version, config_hash = persisted
        self._policy_dict = dict(policy_dict)
        self._config_hash = config_hash
        self._policy_version = policy_version
        self.moisture_idx.invalidate_on_config_change(
            MoistureIndexPolicy.from_policy_dict(self._policy_dict, self._config_hash)
        )
        self.searcher.invalidate_on_config_change(
            RRFSearchConfig.from_policy_dict(self._policy_dict, self._config_hash)
        )
        self.scorer.update_policy(
            ScorerPolicy.from_policy_dict(self._policy_dict, self._config_hash)
        )
        self.ledger.bind_active_config_hash(self._config_hash)

    def _replay_durable_journals(self) -> None:
        """Replay durable intake deltas and clog tombstones after process restart.

        The in-memory inverted segments and tombstone registry are not part of the
        SQLite WAL pages, so a service outage would otherwise lose the published
        generation's queryable state. The journals reconstruct every epoch segment
        in original append order; the epoch pointer still decides the online view,
        so STAGED (uncommitted trial) epochs never leak into online recall.
        """
        journal = self.receipts.load_intake_journal()
        groups: Dict[int, List[HopperDeltaRecord]] = {}
        order: List[int] = []
        for epoch_id, payload in journal:
            record = HopperDeltaRecord(
                event_id=payload["event_id"],
                seq_no=int(payload.get("seq_no", 0)),
                op=payload["op"],
                hopper_id=payload["hopper_id"],
                silo_id=payload["silo_id"],
                spout_code=payload["spout_code"],
                berth_lane=payload["berth_lane"],
                canonical_grade=payload["canonical_grade"],
                raw_grade=payload.get("raw_grade", payload["canonical_grade"]),
                moisture_pct=payload.get("moisture_pct"),
                dew_margin_c=payload.get("dew_margin_c"),
                discharge_tph=float(payload["discharge_tph"]),
                baghouse_dp_kpa=float(payload.get("baghouse_dp_kpa", 1.3)),
                silo_head_m=float(payload.get("silo_head_m", 15.0)),
                window_start=int(payload["window_start"]),
                window_end=int(payload["window_end"]),
                historical_rank=int(payload.get("historical_rank", 5)),
                historical_completion=float(payload.get("historical_completion", 0.9)),
                content_digest=payload.get("content_digest", "replayed"),
                missing_fields=tuple(payload.get("missing_fields", ())),
            )
            if epoch_id not in groups:
                groups[epoch_id] = []
                order.append(epoch_id)
            groups[epoch_id].append(record)
        for epoch_id in order:
            self.moisture_idx.apply_deltas(groups[epoch_id], epoch_id=epoch_id)

        tombstone_rows = self.receipts.load_tombstone_journal()
        if tombstone_rows:
            self.revoker.restore_tombstone_journal(tombstone_rows)

    def _build_query(self, query_dict: Mapping[str, Any]) -> BerthSearchQuery:
        """Normalize a raw query mapping into the frozen BerthSearchQuery contract."""
        raw_grade = str(
            query_dict.get("cement_grade_raw", query_dict.get("canonical_grade", "PO42.5"))
        )
        canonical = str(query_dict.get("canonical_grade") or self.intake.alias_dsu.canonical(raw_grade))
        return BerthSearchQuery(
            query_id=str(query_dict.get("query_id", "Q-LIVE")),
            canonical_grade=canonical,
            preferred_berth=str(query_dict.get("preferred_berth", "NORTH-1")).upper(),
            min_tph=float(query_dict.get("min_tph", 120.0)),
            max_moisture_pct=float(query_dict.get("max_moisture_pct", 0.65)),
            window_start=int(query_dict.get("window_start", 480)),
            window_end=int(query_dict.get("window_end", 540)),
            top_k=int(query_dict.get("top_k", 5)),
        )

    @staticmethod
    def _query_echo(query_dict: Mapping[str, Any], query: BerthSearchQuery) -> Dict[str, Any]:
        """Build the JSON query snapshot embedded in every receipt."""
        return {
            "query_id": query.query_id,
            "cement_grade_raw": str(query_dict.get("cement_grade_raw", query.canonical_grade)),
            "canonical_grade": query.canonical_grade,
            "preferred_berth": query.preferred_berth,
            "min_tph": query.min_tph,
            "max_moisture_pct": query.max_moisture_pct,
            "window_start": query.window_start,
            "window_end": query.window_end,
            "top_k": query.top_k,
        }

    def _execute_search(
        self, query: BerthSearchQuery, epoch_id: int
    ) -> tuple[Any, BerthSearchResult]:
        """Run RRF retrieval against one epoch's segment lookup."""
        lookup = self.moisture_idx.lookup_epoch(epoch_id)
        search_res = self.searcher.search(query, lookup, self.revoker)
        return lookup, search_res

    def _require_committed_epoch(self, epoch_id: int) -> Any:
        """Return the epoch record only when it is a published COMMITTED generation."""
        record = self.vault.get_epoch(epoch_id)
        if record is None:
            raise RuntimeError(f"ERR_UNKNOWN_EPOCH: epoch_id={epoch_id}")
        if record.status != "COMMITTED":
            raise RuntimeError(
                f"ERR_ONLINE_EPOCH_NOT_COMMITTED: epoch_id={epoch_id} status={record.status}; "
                "uncommitted loading increments must not enter online recall"
            )
        return record

    def _supersede_active_receipt(self, old_receipt_id: Optional[str], new_receipt_id: str) -> None:
        """Mark a replaced receipt SUPERSEDED only when it is still ACTIVE.

        A receipt already marked VOIDED (a checked result explicitly 作废) keeps that
        audit state; the new rescheduled receipt is linked from the trial history.
        """
        if not old_receipt_id or old_receipt_id == new_receipt_id:
            return
        try:
            old = self.receipts.get_receipt(old_receipt_id)
        except Exception:  # noqa: BLE001 - missing history row must not block reschedule
            return
        if old.receipt_status == "ACTIVE":
            self.receipts.mark_receipt_status(
                old_receipt_id, RECEIPT_SUPERSEDED, superseded_by=new_receipt_id
            )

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
        journaled = self.receipts.append_intake_journal(
            epoch_id=staged.epoch_id,
            batch_id=f"intake-e{staged.epoch_id}-{upstream_digest}",
            records=summary.accepted,
        )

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
            "journaled_event_count": journaled,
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

        for tombstone in decision.applied_tombstones:
            self.receipts.record_tombstone_journal(tombstone)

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
            self.receipts.mark_tombstones_cleared(ptr.active_epoch_id)

        return {
            "revocation": decision.to_dict(),
            "rolled_back": rolled_back_ptr is not None,
            "pointer": (rolled_back_ptr or self.active_pointer()).to_dict(),
        }

    def update_policy(
        self,
        updated_policy: Mapping[str, Any],
        *,
        recompute_trials: bool = True,
    ) -> dict[str, Any]:
        """Apply updated moisture rules and propagate the new config generation.

        The system (not the dispatcher) decides which open trials must be recomputed:
        each trial's bound epoch snapshot is re-tiered under both the old and new
        moisture policy, and a trial is flagged only when a grade-matched candidate
        changes moisture tier (or RRF fusion config changes). Affected trials are
        recomputed immediately when ``recompute_trials`` is True so new rules reach
        试排 as soon as possible; otherwise they are left in NEEDS_RECOMPUTE for
        :meth:`reschedule_trials`. Epoch rebuilds are isolated per generation so
        rolled-back/staged epochs can never resurrect into the active ranking.
        """
        old_hash = self._config_hash
        old_policy_dict = self._policy_dict
        new_policy_dict = dict(updated_policy)
        new_hash = compute_policy_config_hash(new_policy_dict)
        new_policy_version = str(new_policy_dict.get("policy_version", self._policy_version))
        ptr = self.active_pointer()

        old_moisture_policy = self.moisture_idx.policy
        new_moisture_policy = MoistureIndexPolicy.from_policy_dict(new_policy_dict, new_hash)
        rrf_changed = json.dumps(old_policy_dict.get("rrf", {}), sort_keys=True, ensure_ascii=False) != (
            json.dumps(new_policy_dict.get("rrf", {}), sort_keys=True, ensure_ascii=False)
        )

        impact_report = self._build_trial_impact_report(
            old_moisture_policy=old_moisture_policy,
            new_moisture_policy=new_moisture_policy,
            old_hash=old_hash,
            new_hash=new_hash,
            policy_version=new_policy_version,
            rrf_config_changed=rrf_changed,
        )

        self._policy_dict = new_policy_dict
        self._config_hash = new_hash
        self._policy_version = new_policy_version
        self.receipts.save_policy_state(
            self._policy_dict,
            policy_version=self._policy_version,
            config_hash=self._config_hash,
        )

        prop: ConfigPropagationReport = self.vault.propagate_config_hash(
            old_config_hash=old_hash,
            new_config_hash=self._config_hash,
            epoch_id=ptr.active_epoch_id,
            policy_dict=self._policy_dict,
        )
        self.scorer.update_policy(ScorerPolicy.from_policy_dict(self._policy_dict, self._config_hash))

        # Rebuild every generation that may still serve recall: the active published
        # epoch, all STAGED trial epochs, and explicitly trial-bound epochs. ROLLED_BACK
        # generations are deliberately skipped and can never re-enter via rule rebuild.
        rebuild_epoch_ids = {ptr.active_epoch_id}
        for decision in impact_report.decisions:
            rebuild_epoch_ids.add(decision.epoch_id)
        for epoch in self.vault.list_epochs():
            if epoch.status == "STAGED":
                rebuild_epoch_ids.add(epoch.epoch_id)

        rebuilt_seg = None
        rebuilt_epochs: Dict[str, Dict[str, Any]] = {}
        for epoch_id in sorted(rebuild_epoch_ids):
            epoch_record = self.vault.get_epoch(epoch_id)
            if epoch_record is None or epoch_record.status == "ROLLED_BACK":
                continue
            seg = self.moisture_idx.rebuild_epoch_from_snapshot(epoch_id)
            rebuilt_epochs[str(epoch_id)] = {
                "segment_id": seg.segment_id,
                "doc_count": len(seg.docs),
                "epoch_status": epoch_record.status,
            }
            if epoch_id == ptr.active_epoch_id:
                rebuilt_seg = seg
        self.searcher.clear_cache()

        recomputed_receipts: List[Any] = []
        if recompute_trials:
            for decision in impact_report.decisions:
                if not decision.recompute_required:
                    continue
                trial = self.receipts.get_trial(decision.trial_id)
                if trial.status == TRIAL_BLOCKED_ROLLED_BACK:
                    continue
                old_current = trial.current_receipt_id
                receipt, _search_res = self._run_trial_receipt(
                    trial, source=SOURCE_RULE_UPDATE_RECOMPUTE
                )
                self._supersede_active_receipt(old_current, receipt.receipt_id)
                self.receipts.complete_reschedule(trial.trial_id, receipt.receipt_id)
                recomputed_receipts.append(receipt)
        else:
            for decision in impact_report.decisions:
                if decision.recompute_required and decision.decision != DECISION_BLOCKED_ROLLED_BACK:
                    self.receipts.mark_trial_status(decision.trial_id, TRIAL_NEEDS_RECOMPUTE)

        for decision in impact_report.decisions:
            self.receipts.save_trial_impact(decision.trial_id, decision.to_dict())

        self.ledger.record_voucher(
            voucher_type="POLICY_TRIAL_IMPACT",
            epoch_id=ptr.active_epoch_id,
            from_epoch_id=ptr.active_epoch_id,
            config_hash=new_hash,
            version_seq=ptr.version_seq,
            payload={
                "old_config_hash": old_hash,
                "new_config_hash": new_hash,
                "policy_version": new_policy_version,
                "trials_total": len(impact_report.decisions),
                "recompute_required_count": impact_report.recompute_required_count,
                "unaffected_count": impact_report.unaffected_count,
                "recomputed_count": len(recomputed_receipts),
                "decisions": [d.to_dict() for d in impact_report.decisions],
            },
        )

        return {
            "propagation": prop.to_dict(),
            "rebuilt_segment_id": rebuilt_seg.segment_id if rebuilt_seg is not None else None,
            "rebuilt_doc_count": len(rebuilt_seg.docs) if rebuilt_seg is not None else 0,
            "rebuilt_epochs": rebuilt_epochs,
            "trial_impact": impact_report.to_dict(),
            "recomputed_receipts": [r.to_dict() for r in recomputed_receipts],
        }

    def update_policy_from_patch(
        self, patch: Mapping[str, Any], *, recompute_trials: bool = True
    ) -> dict[str, Any]:
        """Merge a partial policy patch (or full ``policy`` document) and apply it."""
        merged = merge_policy_patch(self._policy_dict, patch)
        return self.update_policy(merged, recompute_trials=recompute_trials)

    def search_and_score(
        self,
        query_dict: Mapping[str, Any],
        truck_probe: Optional[Mapping[str, Any]] = None,
        *,
        record_receipt: bool = True,
    ) -> dict[str, Any]:
        """Execute RRF search on the active PUBLISHED epoch and batch-invariant scoring.

        Every online call emits a ``PUBLISHED`` loading-search receipt naming the exact
        committed epoch generation and moisture-rule generation used. Uncommitted staged
        epochs are never reachable here because the pointer only references COMMITTED
        epochs and the status guard below enforces that.
        """
        ptr = self.active_pointer()
        epoch_record = self._require_committed_epoch(ptr.active_epoch_id)
        query = self._build_query(query_dict)
        query_echo = self._query_echo(query_dict, query)
        lookup, search_res = self._execute_search(query, ptr.active_epoch_id)

        receipt_dict: Optional[dict[str, Any]] = None
        if record_receipt:
            receipt = self.receipts.make_receipt(
                stage=STAGE_PUBLISHED,
                query_id=query.query_id,
                query=query_echo,
                search_result=search_res,
                policy_version=self._policy_version,
                epoch_status=epoch_record.status,
                committed=True,
                source=SOURCE_ONLINE_SEARCH,
            )
            self.receipts.persist_receipt(receipt)
            receipt_dict = receipt.to_dict()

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
        search_dict = search_res.to_dict()
        if receipt_dict is not None:
            search_dict.update(
                {
                    "receipt_id": receipt.receipt_id,
                    "stage": STAGE_PUBLISHED,
                    "stage_label": receipt.stage_label,
                    "generation": receipt.generation,
                    "policy_version": self._policy_version,
                    "rank_signature": receipt.rank_signature,
                }
            )
        return {
            "search": search_dict,
            "score_cards": [card.to_dict() for card in score_cards],
            "receipt": receipt_dict,
        }

    # ------------------------------------------------- 试排回执与交班重排治理

    def _build_trial_impact_report(
        self,
        *,
        old_moisture_policy: MoistureIndexPolicy,
        new_moisture_policy: MoistureIndexPolicy,
        old_hash: str,
        new_hash: str,
        policy_version: str,
        rrf_config_changed: bool,
    ) -> PolicyTrialImpactReport:
        """System-side impact judgment for every registered trial.

        For each trial we inspect the docs of its own bound epoch snapshot and
        re-classify grade-matched candidates under both rule generations. A tier
        transition (or an RRF fusion-config change) means the receipt may change and
        the trial must be recomputed; otherwise the existing receipt remains valid.
        Rolled-back epochs are blocked outright.
        """
        decisions: List[TrialImpactDecision] = []
        for trial in self.receipts.list_trials():
            query = trial.query or {}
            query_id = str(query.get("query_id", "Q-TRIAL"))
            canonical_grade = str(
                query.get("canonical_grade")
                or self.intake.alias_dsu.canonical(str(query.get("cement_grade_raw", "PO42.5")))
            )
            epoch_record = self.vault.get_epoch(trial.epoch_id)
            if epoch_record is not None and epoch_record.status == "ROLLED_BACK":
                decisions.append(
                    TrialImpactDecision(
                        trial_id=trial.trial_id,
                        epoch_id=trial.epoch_id,
                        query_id=query_id,
                        old_config_hash=old_hash,
                        new_config_hash=new_hash,
                        recompute_required=False,
                        decision=DECISION_BLOCKED_ROLLED_BACK,
                        reason="绑定档期已回滚，规则更新不得使其重新入榜或重算",
                    )
                )
                continue

            snapshot = self.moisture_idx.epoch_snapshot_docs(trial.epoch_id)
            tier_changes: List[Dict[str, Any]] = []
            for hopper_id in sorted(snapshot.keys()):
                doc = snapshot[hopper_id]
                if doc.canonical_grade != canonical_grade:
                    continue
                old_tier = classify_moisture_tier(
                    doc.moisture_pct, doc.dew_margin_c, old_moisture_policy
                )
                new_tier = classify_moisture_tier(
                    doc.moisture_pct, doc.dew_margin_c, new_moisture_policy
                )
                if old_tier != new_tier:
                    tier_changes.append(
                        {
                            "hopper_id": hopper_id,
                            "old_tier": old_tier,
                            "new_tier": new_tier,
                            "moisture_pct": doc.moisture_pct,
                            "dew_margin_c": doc.dew_margin_c,
                        }
                    )

            affected = tuple(c["hopper_id"] for c in tier_changes)
            if tier_changes:
                decisions.append(
                    TrialImpactDecision(
                        trial_id=trial.trial_id,
                        epoch_id=trial.epoch_id,
                        query_id=query_id,
                        old_config_hash=old_hash,
                        new_config_hash=new_hash,
                        recompute_required=True,
                        decision=DECISION_RECOMPUTE_TIER_CHANGE,
                        reason=(
                            f"{len(tier_changes)} 个候选防潮等级随规则代次变化: "
                            + ",".join(affected)
                        ),
                        affected_hopper_ids=affected,
                        tier_changes=tuple(tier_changes),
                    )
                )
            elif rrf_config_changed:
                decisions.append(
                    TrialImpactDecision(
                        trial_id=trial.trial_id,
                        epoch_id=trial.epoch_id,
                        query_id=query_id,
                        old_config_hash=old_hash,
                        new_config_hash=new_hash,
                        recompute_required=True,
                        decision=DECISION_RECOMPUTE_RANKING_CONFIG,
                        reason="RRF 融合权重/k 配置代次变化，排序可能改变",
                    )
                )
            else:
                decisions.append(
                    TrialImpactDecision(
                        trial_id=trial.trial_id,
                        epoch_id=trial.epoch_id,
                        query_id=query_id,
                        old_config_hash=old_hash,
                        new_config_hash=new_hash,
                        recompute_required=False,
                        decision=DECISION_NO_IMPACT,
                        reason="新防潮规则不改变该试排候选的防潮等级与排序输入，原回执继续有效",
                        affected_hopper_ids=(),
                        tier_changes=(),
                    )
                )
        return PolicyTrialImpactReport(
            old_config_hash=old_hash,
            new_config_hash=new_hash,
            policy_version=policy_version,
            decisions=tuple(decisions),
            generated_at=_utc_now_iso(),
        )

    def _run_trial_receipt(
        self,
        trial: Any,
        *,
        source: str,
    ) -> tuple[Any, BerthSearchResult]:
        """Execute a trial query against the trial's bound epoch and persist a TRIAL receipt."""
        epoch_record = self.vault.get_epoch(trial.epoch_id)
        if epoch_record is not None and epoch_record.status == "ROLLED_BACK":
            raise TrialEpochRolledBackError(
                trial.trial_id, trial.epoch_id, epoch_record.note
            )
        query = self._build_query(trial.query)
        _lookup, search_res = self._execute_search(query, trial.epoch_id)
        receipt = self.receipts.make_receipt(
            stage=STAGE_TRIAL,
            query_id=query.query_id,
            query=trial.query,
            search_result=search_res,
            policy_version=self._policy_version,
            trial_id=trial.trial_id,
            epoch_status=epoch_record.status if epoch_record else "",
            committed=bool(epoch_record is not None and epoch_record.status == "COMMITTED"),
            source=source,
        )
        self.receipts.persist_receipt(receipt)
        return receipt, search_res

    def create_trial_schedule(
        self,
        query_dict: Mapping[str, Any],
        *,
        trial_id: Optional[str] = None,
        epoch_id: Optional[int] = None,
        name: Optional[str] = None,
    ) -> dict[str, Any]:
        """Register a 试排 (trial) schedule and compute its first generation-labeled receipt.

        ``epoch_id`` defaults to the active published generation; pass a STAGED epoch id
        from ``ingest_and_stage(auto_commit=False)`` to trial uncommitted loading increments.
        """
        ptr = self.active_pointer()
        target_epoch = int(epoch_id) if epoch_id is not None else ptr.active_epoch_id
        epoch_record = self.vault.get_epoch(target_epoch)
        if epoch_record is None:
            raise RuntimeError(f"ERR_UNKNOWN_TRIAL_EPOCH: epoch_id={target_epoch}")
        if epoch_record.status == "ROLLED_BACK":
            raise TrialEpochRolledBackError(trial_id or "<new>", target_epoch, epoch_record.note)

        query = self._build_query(query_dict)
        query_echo = self._query_echo(query_dict, query)
        tid = trial_id or f"TRL-{uuid.uuid4().hex[:10].upper()}"
        trial = self.receipts.register_trial(
            trial_id=tid,
            name=name or f"试排 {query.query_id} @E{target_epoch}",
            epoch_id=target_epoch,
            query=query_echo,
        )
        receipt, search_res = self._run_trial_receipt(trial, source="TRIAL_RUN")
        trial = self.receipts.attach_receipt(tid, receipt.receipt_id)
        search_dict = search_res.to_dict()
        search_dict.update(
            {
                "receipt_id": receipt.receipt_id,
                "stage": STAGE_TRIAL,
                "stage_label": receipt.stage_label,
                "generation": receipt.generation,
                "policy_version": self._policy_version,
                "rank_signature": receipt.rank_signature,
                "trial_id": tid,
            }
        )
        self.ledger.record_voucher(
            voucher_type="TRIAL_RECEIPT",
            epoch_id=target_epoch,
            from_epoch_id=ptr.active_epoch_id,
            config_hash=self._config_hash,
            version_seq=ptr.version_seq,
            payload={
                "trial_id": tid,
                "receipt_id": receipt.receipt_id,
                "stage": STAGE_TRIAL,
                "ranked_hopper_ids": list(receipt.ranked_hopper_ids),
                "rank_signature": receipt.rank_signature,
            },
        )
        return {
            "trial": trial.to_dict(),
            "receipt": receipt.to_dict(),
            "search": search_dict,
        }

    def review_trial_schedule(
        self,
        trial_id: str,
        *,
        reviewer: str = "shift-dispatcher",
        decision: str = "checked",
    ) -> dict[str, Any]:
        """Mark a trial receipt as checked/verified (核过) before shift handover."""
        trial = self.receipts.get_trial(trial_id)
        updated = self.receipts.mark_trial_reviewed(trial_id, reviewer=reviewer)
        receipt = self.receipts.get_receipt(trial.current_receipt_id) if trial.current_receipt_id else None
        ptr = self.active_pointer()
        self.ledger.record_voucher(
            voucher_type="TRIAL_REVIEW",
            epoch_id=trial.epoch_id,
            from_epoch_id=ptr.active_epoch_id,
            config_hash=self._config_hash,
            version_seq=ptr.version_seq,
            payload={
                "trial_id": trial_id,
                "reviewer": reviewer,
                "decision": decision,
                "checked_receipt_id": updated.checked_receipt_id,
                "rank_signature": receipt.rank_signature if receipt else None,
            },
        )
        return {"trial": updated.to_dict(), "receipt": receipt.to_dict() if receipt else None}

    def void_trial_schedule(
        self,
        trial_id: str,
        *,
        reason: str = "checked_result_voided_before_handover",
    ) -> dict[str, Any]:
        """Void a previously checked trial result (作废) and queue it for reschedule."""
        trial = self.receipts.get_trial(trial_id)
        updated = self.receipts.mark_trial_voided(trial_id, reason)
        ptr = self.active_pointer()
        self.ledger.record_voucher(
            voucher_type="TRIAL_VOID",
            epoch_id=trial.epoch_id,
            from_epoch_id=ptr.active_epoch_id,
            config_hash=self._config_hash,
            version_seq=ptr.version_seq,
            payload={
                "trial_id": trial_id,
                "reason": reason,
                "voided_receipt_id": trial.checked_receipt_id or trial.current_receipt_id,
            },
        )
        return {"trial": updated.to_dict()}

    def reschedule_trials(self, trial_id: Optional[str] = None) -> dict[str, Any]:
        """Re-run trials with the current moisture-rule generation.

        With ``trial_id`` given, reschedule exactly that trial; otherwise reschedule
        every trial in NEEDS_RECOMPUTE or VOID_PENDING_RESCHEDULE. A new receipt is
        always produced and the previous current receipt is superseded.
        """
        if trial_id is not None:
            targets = [self.receipts.get_trial(trial_id)]
        else:
            targets = list(self.receipts.due_trials())

        rescheduled: List[Dict[str, Any]] = []
        for trial in targets:
            old_receipt_id = trial.current_receipt_id
            receipt, _search_res = self._run_trial_receipt(trial, source=SOURCE_RESCHEDULE)
            self._supersede_active_receipt(old_receipt_id, receipt.receipt_id)
            updated = self.receipts.complete_reschedule(trial.trial_id, receipt.receipt_id)
            rescheduled.append(
                {
                    "trial_id": trial.trial_id,
                    "epoch_id": trial.epoch_id,
                    "new_receipt_id": receipt.receipt_id,
                    "old_receipt_id": old_receipt_id,
                    "ranked_hopper_ids": list(receipt.ranked_hopper_ids),
                    "rank_signature": receipt.rank_signature,
                    "policy_version": receipt.policy_version,
                    "config_hash": receipt.config_hash,
                    "reschedule_count": updated.reschedule_count,
                }
            )
            ptr = self.active_pointer()
            self.ledger.record_voucher(
                voucher_type="TRIAL_RESCHEDULE",
                epoch_id=trial.epoch_id,
                from_epoch_id=ptr.active_epoch_id,
                config_hash=self._config_hash,
                version_seq=ptr.version_seq,
                payload={
                    "trial_id": trial.trial_id,
                    "new_receipt_id": receipt.receipt_id,
                    "old_receipt_id": old_receipt_id,
                    "reason": trial.void_reason or "system_rule_recompute",
                },
            )
        return {"rescheduled_count": len(rescheduled), "rescheduled": rescheduled}

    def handover_shift(self, *, reviewer: str = "shift-dispatcher", auto_reschedule: bool = True) -> dict[str, Any]:
        """Run the shift-handover sweep: enumerate checked trials and force voided/due ones to re-plan."""
        all_trials = self.receipts.list_trials()
        reviewed_ids = tuple(t.trial_id for t in all_trials if t.checked_receipt_id and t.reviewed_at)
        due = list(self.receipts.due_trials())
        due_ids = tuple(t.trial_id for t in due)

        rescheduled: List[Dict[str, Any]] = []
        if auto_reschedule and due:
            result = self.reschedule_trials()
            rescheduled = result["rescheduled"]

        remaining = tuple(t.trial_id for t in self.receipts.due_trials())
        report = ShiftHandoverReport(
            handover_id=f"HO-{uuid.uuid4().hex[:10].upper()}",
            generated_at=_utc_now_iso(),
            reviewer=reviewer,
            reviewed_trial_ids=reviewed_ids,
            due_trial_ids=due_ids,
            rescheduled=tuple(rescheduled),
            remaining_due_trial_ids=remaining,
        )
        ptr = self.active_pointer()
        self.ledger.record_voucher(
            voucher_type="SHIFT_HANDOVER",
            epoch_id=ptr.active_epoch_id,
            from_epoch_id=ptr.active_epoch_id,
            config_hash=self._config_hash,
            version_seq=ptr.version_seq,
            payload=report.to_dict(),
        )
        return report.to_dict()

    def list_receipts(
        self,
        *,
        stage: Optional[str] = None,
        trial_id: Optional[str] = None,
        query_id: Optional[str] = None,
        status: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        """List persisted receipts as dictionaries with the stage/generation labels."""
        return [
            r.to_dict()
            for r in self.receipts.list_receipts(
                stage=stage, trial_id=trial_id, query_id=query_id, status=status
            )
        ]

    def list_trials(self, *, status: Optional[str] = None) -> list[dict[str, Any]]:
        """List trial schedules as dictionaries."""
        return [t.to_dict() for t in self.receipts.list_trials(status=status)]

    # ------------------------------------------------------------- 中断恢复

    def recover_after_outage(self, *, verify_ranking: bool = True) -> dict[str, Any]:
        """Recover after a service interruption and prove published recall is unchanged.

        Durable intake/tombstone journals are replayed in the constructor, so the live
        index can be deterministically re-executed. Each persisted PUBLISHED receipt for
        the active epoch is re-run and its rank signature compared with the pre-outage
        receipt. The persisted receipts themselves are returned as the canonical recall
        lists/order; if any recomputation diverges, ``snapshot_fallback`` is set and the
        stored receipt remains the authoritative recovered ranking.
        """
        ptr = self.active_pointer()
        latest = self.receipts.latest_published_receipts_by_query(epoch_id=ptr.active_epoch_id)
        checks: List[RecoveryCheck] = []
        canonical: List[Any] = []
        mismatch_count = 0

        for query_id, receipt in sorted(latest.items()):
            expected_rank = receipt.ranked_hopper_ids
            actual_rank: Tuple[str, ...] = ()
            verification = "MATCH"
            detail = ""
            if verify_ranking:
                try:
                    query = self._build_query(receipt.query)
                    _lookup, fresh_result = self._execute_search(query, ptr.active_epoch_id)
                    actual_rank = tuple(h.hopper_id for h in fresh_result.hits)
                    fresh_signature = self.receipts.signature_for_result(STAGE_PUBLISHED, fresh_result)
                    if actual_rank != expected_rank or fresh_signature != receipt.rank_signature:
                        verification = "MISMATCH"
                        mismatch_count += 1
                        detail = (
                            f"expected={list(expected_rank)} actual={list(actual_rank)} "
                            f"sig_stored={receipt.rank_signature} sig_replay={fresh_signature} "
                            f"status_stored={receipt.search_status} status_replay={fresh_result.status}"
                        )
                except Exception as exc:  # noqa: BLE001 - recovery must report, not crash
                    verification = "NOT_REPLAYABLE"
                    mismatch_count += 1
                    detail = f"replay_error: {type(exc).__name__}: {exc}"
            else:
                actual_rank = expected_rank
                verification = "SNAPSHOT_ONLY"
            checks.append(
                RecoveryCheck(
                    query_id=query_id,
                    receipt_id=receipt.receipt_id,
                    epoch_id=receipt.epoch_id,
                    verification=verification,
                    expected_rank=expected_rank,
                    actual_rank=actual_rank or expected_rank,
                    rank_signature=receipt.rank_signature,
                    detail=detail,
                )
            )
            canonical.append(receipt)

        report = RecoveryReport(
            recovered_at=_utc_now_iso(),
            db_path=str(self.wal.db_path),
            active_epoch_id=ptr.active_epoch_id,
            version_seq=ptr.version_seq,
            replay_event_count=self.receipts.count_intake_journal(),
            replay_tombstone_count=self.receipts.count_tombstone_journal(),
            published_receipt_count=len(latest),
            verified_count=sum(1 for c in checks if c.verification == "MATCH"),
            mismatch_count=mismatch_count,
            snapshot_fallback=mismatch_count > 0,
            checks=tuple(checks),
            canonical_receipts=tuple(canonical),
        )
        self.ledger.record_voucher(
            voucher_type="RECOVERY_RESTORE",
            epoch_id=ptr.active_epoch_id,
            from_epoch_id=ptr.active_epoch_id,
            config_hash=self._config_hash,
            version_seq=ptr.version_seq,
            payload={
                "consistent": report.consistent,
                "published_receipt_count": report.published_receipt_count,
                "verified_count": report.verified_count,
                "mismatch_count": report.mismatch_count,
                "checks": [c.to_dict() for c in checks],
            },
        )
        return report.to_dict()

    def run_trial_governance_demo(self, export_dir: str | Path = "/tmp/silo_trial_demo") -> dict[str, Any]:
        """Run the full 试排/发布回执 governance narrative for manual verification."""
        root = _project_root()
        deltas = json.loads((root / "sample_data/hopper_schedule_deltas.json").read_text(encoding="utf-8"))
        queries_doc = json.loads((root / "sample_data/dispatch_search_queries.json").read_text(encoding="utf-8"))
        query = queries_doc["queries"][0]

        online_before = self.search_and_score(query)
        intake_res = self.ingest_and_stage(deltas["events"], auto_commit=False)
        staged_epoch = intake_res["staged_epoch"]["epoch_id"]

        trial = self.create_trial_schedule(
            query, trial_id="TRL-DEMO-01", epoch_id=staged_epoch, name="AM 班试排 Q-PO425-NORTH"
        )
        reviewed = self.review_trial_schedule("TRL-DEMO-01", reviewer="dispatcher-lin")
        voided = self.void_trial_schedule("TRL-DEMO-01", reason="交班前复核：防潮阈值规则即将更新，原核过回执作废")

        tweaked = dict(self._policy_dict)
        tweaked["policy_version"] = "2026.12.v2-moisture"
        tweaked["moisture_thresholds"] = dict(self._policy_dict["moisture_thresholds"])
        tweaked["moisture_thresholds"]["dry_seal_max_pct"] = 0.30
        impact = self.update_policy(tweaked, recompute_trials=False)
        rescheduled = self.reschedule_trials()
        handover = self.handover_shift(auto_reschedule=False)

        committed = self.vault.commit_epoch(
            target_epoch_id=staged_epoch, expected_version=int(intake_res["pointer"]["version_seq"])
        )
        online_after = self.search_and_score(query)
        recovery = self.recover_after_outage()
        receipt_path = Path(export_dir) / "trial_governance_receipts.json"
        receipt_path.parent.mkdir(parents=True, exist_ok=True)
        receipt_path.write_text(
            json.dumps(
                {
                    "online_before": online_before["receipt"],
                    "trial_initial": trial["receipt"],
                    "reviewed_receipt_id": reviewed["trial"]["checked_receipt_id"],
                    "voided_trial": voided["trial"],
                    "policy_impact": impact["trial_impact"],
                    "rescheduled": rescheduled,
                    "handover": handover,
                    "online_after": online_after["receipt"],
                    "recovery": recovery,
                },
                ensure_ascii=False,
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        return {
            "mode": "trial_governance_demo",
            "receipt_export_path": str(receipt_path),
            "online_before_rank": online_before["receipt"]["ranked_hopper_ids"],
            "trial_initial_rank": trial["receipt"]["ranked_hopper_ids"],
            "trial_final_rank": rescheduled["rescheduled"][0]["ranked_hopper_ids"] if rescheduled["rescheduled"] else [],
            "policy_impact_summary": {
                k: impact["trial_impact"][k]
                for k in ("trials_total", "recompute_required_count", "unaffected_count")
            },
            "handover_remaining_due": handover["remaining_due_trial_ids"],
            "online_after_rank": online_after["receipt"]["ranked_hopper_ids"],
            "recovery_consistent": recovery["consistent"],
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
