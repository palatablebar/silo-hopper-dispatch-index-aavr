"""Atomic hopper epoch vault with SQLite WAL BEGIN IMMEDIATE optimistic locking and config propagation."""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any, List, Mapping, Optional, Tuple

from silo_hopper_index.moisture_slot_idx.contracts import MoistureIndexPolicy
from silo_hopper_index.moisture_slot_idx.service import MoistureSlotIndexService
from silo_hopper_index.silo_index_ledger.service import SiloIndexLedgerService
from silo_hopper_index.spout_berth_search.contracts import RRFSearchConfig
from silo_hopper_index.spout_berth_search.service import SpoutBerthSearchService
from silo_hopper_index.wal_engine import WalStorageEngine

from .contracts import (
    ConfigPropagationReport,
    EpochPointerState,
    EpochRecord,
    StaleEpochConflictError,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def compute_policy_config_hash(policy_dict: Mapping[str, Any]) -> str:
    """Compute canonical SHA-256 config_hash over silo policy thresholds and weights."""
    canonical = json.dumps(policy_dict, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


class HopperEpochVaultService:
    """Coordinates atomic epoch switching/rollback and config_hash invalidation propagation."""

    POINTER_NAME = "primary_hopper_view"

    def __init__(
        self,
        wal_engine: WalStorageEngine,
        moisture_index: Optional[MoistureSlotIndexService] = None,
        search_service: Optional[SpoutBerthSearchService] = None,
        ledger_service: Optional[SiloIndexLedgerService] = None,
    ) -> None:
        self._wal = wal_engine
        self._moisture_index = moisture_index
        self._search_service = search_service
        self._ledger_service = ledger_service

    def bind_downstream(
        self,
        moisture_index: Optional[MoistureSlotIndexService] = None,
        search_service: Optional[SpoutBerthSearchService] = None,
        ledger_service: Optional[SiloIndexLedgerService] = None,
    ) -> None:
        """Bind or update downstream services targeted by config_hash invalidation."""
        if moisture_index is not None:
            self._moisture_index = moisture_index
        if search_service is not None:
            self._search_service = search_service
        if ledger_service is not None:
            self._ledger_service = ledger_service

    def current_pointer(self) -> Optional[EpochPointerState]:
        """Return active generation pointer state, or None if uninitialized."""
        conn = self._wal.connect()
        try:
            row = conn.execute(
                "SELECT pointer_name, active_epoch_id, previous_epoch_id, version_seq, config_hash, updated_at "
                "FROM epoch_pointer WHERE pointer_name = ?",
                (self.POINTER_NAME,),
            ).fetchone()
            if row is None:
                return None
            return EpochPointerState(
                pointer_name=row["pointer_name"],
                active_epoch_id=int(row["active_epoch_id"]),
                previous_epoch_id=int(row["previous_epoch_id"]),
                version_seq=int(row["version_seq"]),
                config_hash=row["config_hash"],
                updated_at=row["updated_at"],
            )
        finally:
            conn.close()

    def list_epochs(self) -> Tuple[EpochRecord, ...]:
        """List all recorded hopper index generations ordered by epoch_id."""
        conn = self._wal.connect()
        try:
            rows = conn.execute(
                "SELECT epoch_id, parent_epoch_id, status, config_hash, policy_version, "
                "upstream_digest, doc_count, note, created_at FROM epochs ORDER BY epoch_id ASC"
            ).fetchall()
            return tuple(
                EpochRecord(
                    epoch_id=int(r["epoch_id"]),
                    parent_epoch_id=int(r["parent_epoch_id"]),
                    status=r["status"],
                    config_hash=r["config_hash"],
                    policy_version=r["policy_version"],
                    upstream_digest=r["upstream_digest"],
                    doc_count=int(r["doc_count"]),
                    note=r["note"],
                    created_at=r["created_at"],
                )
                for r in rows
            )
        finally:
            conn.close()

    def get_epoch(self, epoch_id: int) -> Optional[EpochRecord]:
        """Fetch a single epoch record by id, or None when unknown."""
        conn = self._wal.connect()
        try:
            r = conn.execute(
                "SELECT epoch_id, parent_epoch_id, status, config_hash, policy_version, "
                "upstream_digest, doc_count, note, created_at FROM epochs WHERE epoch_id = ?",
                (int(epoch_id),),
            ).fetchone()
            if r is None:
                return None
            return EpochRecord(
                epoch_id=int(r["epoch_id"]),
                parent_epoch_id=int(r["parent_epoch_id"]),
                status=r["status"],
                config_hash=r["config_hash"],
                policy_version=r["policy_version"],
                upstream_digest=r["upstream_digest"],
                doc_count=int(r["doc_count"]),
                note=r["note"],
                created_at=r["created_at"],
            )
        finally:
            conn.close()

    def bootstrap_epoch_one(
        self,
        config_hash: str,
        policy_version: str,
        doc_count: int,
        note: str = "Initial healthy hopper seed",
    ) -> EpochPointerState:
        """Idempotently initialize epoch 1 and primary pointer inside BEGIN IMMEDIATE."""
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            existing = conn.execute(
                "SELECT pointer_name, active_epoch_id, previous_epoch_id, version_seq, config_hash, updated_at "
                "FROM epoch_pointer WHERE pointer_name = ?",
                (self.POINTER_NAME,),
            ).fetchone()
            if existing is not None:
                return EpochPointerState(
                    pointer_name=existing["pointer_name"],
                    active_epoch_id=int(existing["active_epoch_id"]),
                    previous_epoch_id=int(existing["previous_epoch_id"]),
                    version_seq=int(existing["version_seq"]),
                    config_hash=existing["config_hash"],
                    updated_at=existing["updated_at"],
                )
            conn.execute(
                """
                INSERT INTO epochs (
                    epoch_id, parent_epoch_id, status, config_hash, policy_version,
                    upstream_digest, doc_count, note, created_at
                ) VALUES (1, 0, 'COMMITTED', ?, ?, 'seed-genesis', ?, ?, ?)
                """,
                (config_hash, policy_version, doc_count, note, now),
            )
            conn.execute(
                """
                INSERT INTO epoch_pointer (
                    pointer_name, active_epoch_id, previous_epoch_id, version_seq, config_hash, updated_at
                ) VALUES (?, 1, 0, 1, ?, ?)
                """,
                (self.POINTER_NAME, config_hash, now),
            )
        return self.current_pointer()  # type: ignore[return-value]

    def stage_epoch(
        self,
        parent_epoch_id: int,
        config_hash: str,
        policy_version: str,
        upstream_digest: str,
        doc_count: int,
        note: str = "Staged incremental segment epoch",
    ) -> EpochRecord:
        """Allocate and persist a new STAGED epoch ready for atomic pointer commit."""
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            max_row = conn.execute("SELECT COALESCE(MAX(epoch_id), 0) AS max_id FROM epochs").fetchone()
            next_id = int(max_row["max_id"]) + 1
            conn.execute(
                """
                INSERT INTO epochs (
                    epoch_id, parent_epoch_id, status, config_hash, policy_version,
                    upstream_digest, doc_count, note, created_at
                ) VALUES (?, ?, 'STAGED', ?, ?, ?, ?, ?, ?)
                """,
                (next_id, parent_epoch_id, config_hash, policy_version, upstream_digest, doc_count, note, now),
            )
        return EpochRecord(
            epoch_id=next_id,
            parent_epoch_id=parent_epoch_id,
            status="STAGED",
            config_hash=config_hash,
            policy_version=policy_version,
            upstream_digest=upstream_digest,
            doc_count=doc_count,
            note=note,
            created_at=now,
        )

    def propagate_config_hash(
        self,
        old_config_hash: str,
        new_config_hash: str,
        epoch_id: int,
        policy_dict: Optional[Mapping[str, Any]] = None,
    ) -> ConfigPropagationReport:
        """Propagate config_hash change to moisture_slot_idx, spout_berth_search, and silo_index_ledger."""
        moisture_count = 0
        search_count = 0
        ledger_count = 0
        affected: List[str] = []
        raw_policy = policy_dict or {}

        if self._moisture_index is not None:
            new_m_policy = MoistureIndexPolicy.from_policy_dict(raw_policy, config_hash=new_config_hash)
            moisture_count = self._moisture_index.invalidate_on_config_change(new_m_policy)
            affected.append("moisture_slot_idx")

        if self._search_service is not None:
            new_s_cfg = RRFSearchConfig.from_policy_dict(raw_policy, config_hash=new_config_hash)
            search_count = self._search_service.invalidate_on_config_change(new_s_cfg)
            affected.append("spout_berth_search")

        if self._ledger_service is not None:
            ledger_count = self._ledger_service.invalidate_on_config_change(new_config_hash, epoch_id=epoch_id)
            affected.append("silo_index_ledger")

        if old_config_hash != new_config_hash:
            with self._wal.immediate_tx() as conn:
                conn.execute(
                    """
                    INSERT INTO config_invalidations (
                        old_config_hash, new_config_hash, epoch_id, affected_modules, created_at
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (old_config_hash, new_config_hash, epoch_id, ",".join(affected), _utc_now_iso()),
                )

        return ConfigPropagationReport(
            old_config_hash=old_config_hash,
            new_config_hash=new_config_hash,
            epoch_id=epoch_id,
            moisture_segments_invalidated=moisture_count,
            search_queries_evicted=search_count,
            ledger_vouchers_superseded=ledger_count,
            affected_modules=tuple(affected),
        )

    def commit_epoch(
        self,
        target_epoch_id: int,
        expected_version: int,
        policy_dict: Optional[Mapping[str, Any]] = None,
    ) -> Tuple[EpochPointerState, Optional[ConfigPropagationReport]]:
        """Atomically switch active epoch pointer inside BEGIN IMMEDIATE with version_seq guard."""
        now = _utc_now_iso()
        old_hash = ""
        new_hash = ""
        old_epoch_id = 0
        new_version = expected_version + 1

        with self._wal.immediate_tx() as conn:
            ptr = conn.execute(
                "SELECT active_epoch_id, previous_epoch_id, version_seq, config_hash "
                "FROM epoch_pointer WHERE pointer_name = ?",
                (self.POINTER_NAME,),
            ).fetchone()
            if ptr is None:
                raise RuntimeError("ERR_POINTER_UNINITIALIZED: call bootstrap_epoch_one first")
            actual_version = int(ptr["version_seq"])
            if actual_version != expected_version:
                raise StaleEpochConflictError(expected_version, actual_version, "commit_epoch")

            target_row = conn.execute(
                "SELECT epoch_id, config_hash, status FROM epochs WHERE epoch_id = ?",
                (target_epoch_id,),
            ).fetchone()
            if target_row is None:
                raise ValueError(f"ERR_UNKNOWN_EPOCH: epoch_id={target_epoch_id}")

            old_epoch_id = int(ptr["active_epoch_id"])
            old_hash = str(ptr["config_hash"])
            new_hash = (
                compute_policy_config_hash(policy_dict)
                if policy_dict is not None
                else str(target_row["config_hash"])
            )

            conn.execute(
                "UPDATE epochs SET status = 'COMMITTED', config_hash = ? WHERE epoch_id = ?",
                (new_hash, target_epoch_id),
            )
            conn.execute(
                """
                UPDATE epoch_pointer
                SET active_epoch_id = ?, previous_epoch_id = ?, version_seq = ?, config_hash = ?, updated_at = ?
                WHERE pointer_name = ?
                """,
                (target_epoch_id, old_epoch_id, new_version, new_hash, now, self.POINTER_NAME),
            )

        prop_report: Optional[ConfigPropagationReport] = None
        if new_hash != old_hash:
            prop_report = self.propagate_config_hash(old_hash, new_hash, target_epoch_id, policy_dict=policy_dict)

        if self._ledger_service is not None:
            self._ledger_service.record_voucher(
                voucher_type="EPOCH_PUBLISH",
                epoch_id=target_epoch_id,
                from_epoch_id=old_epoch_id,
                config_hash=new_hash,
                version_seq=new_version,
                payload={"committed_by": "hopper_epoch_vault", "previous_epoch_id": old_epoch_id},
            )

        updated_ptr = self.current_pointer()
        assert updated_ptr is not None
        return updated_ptr, prop_report

    def rollback_epoch(
        self,
        expected_version: int,
        reason: str = "clog_abort_rollback",
        policy_dict: Optional[Mapping[str, Any]] = None,
    ) -> Tuple[EpochPointerState, Optional[ConfigPropagationReport]]:
        """Atomically roll back active epoch pointer to previous healthy epoch inside BEGIN IMMEDIATE."""
        now = _utc_now_iso()
        old_active = 0
        rollback_target = 0
        old_hash = ""
        target_hash = ""
        new_version = expected_version + 1

        with self._wal.immediate_tx() as conn:
            ptr = conn.execute(
                "SELECT active_epoch_id, previous_epoch_id, version_seq, config_hash "
                "FROM epoch_pointer WHERE pointer_name = ?",
                (self.POINTER_NAME,),
            ).fetchone()
            if ptr is None:
                raise RuntimeError("ERR_POINTER_UNINITIALIZED")
            actual_version = int(ptr["version_seq"])
            if actual_version != expected_version:
                raise StaleEpochConflictError(expected_version, actual_version, "rollback_epoch")

            old_active = int(ptr["active_epoch_id"])
            old_hash = str(ptr["config_hash"])
            candidate_prev = int(ptr["previous_epoch_id"])
            if candidate_prev <= 0 or candidate_prev == old_active:
                fallback = conn.execute(
                    "SELECT epoch_id FROM epochs WHERE epoch_id < ? AND status IN ('COMMITTED', 'SUPERSEDED') "
                    "ORDER BY epoch_id DESC LIMIT 1",
                    (old_active,),
                ).fetchone()
                if fallback is None:
                    raise RuntimeError("ERR_NO_HEALTHY_ROLLBACK_TARGET")
                candidate_prev = int(fallback["epoch_id"])

            target_row = conn.execute(
                "SELECT epoch_id, config_hash FROM epochs WHERE epoch_id = ?",
                (candidate_prev,),
            ).fetchone()
            if target_row is None:
                raise RuntimeError(f"ERR_ROLLBACK_TARGET_MISSING: epoch_id={candidate_prev}")

            rollback_target = int(target_row["epoch_id"])
            target_hash = str(target_row["config_hash"])

            conn.execute("UPDATE epochs SET status = 'ROLLED_BACK' WHERE epoch_id = ?", (old_active,))
            conn.execute("UPDATE epochs SET status = 'COMMITTED' WHERE epoch_id = ?", (rollback_target,))
            conn.execute(
                """
                UPDATE epoch_pointer
                SET active_epoch_id = ?, previous_epoch_id = ?, version_seq = ?, config_hash = ?, updated_at = ?
                WHERE pointer_name = ?
                """,
                (rollback_target, old_active, new_version, target_hash, now, self.POINTER_NAME),
            )

        prop_report: Optional[ConfigPropagationReport] = None
        if target_hash != old_hash:
            prop_report = self.propagate_config_hash(old_hash, target_hash, rollback_target, policy_dict=policy_dict)

        if self._search_service is not None:
            self._search_service.clear_cache()

        if self._ledger_service is not None:
            self._ledger_service.record_voucher(
                voucher_type="EPOCH_ROLLBACK",
                epoch_id=rollback_target,
                from_epoch_id=old_active,
                config_hash=target_hash,
                version_seq=new_version,
                payload={"reason": reason, "rolled_back_epoch_id": old_active},
            )

        updated_ptr = self.current_pointer()
        assert updated_ptr is not None
        return updated_ptr, prop_report
