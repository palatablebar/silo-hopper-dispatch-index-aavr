"""Durable receipt store, trial-schedule registry, and recovery journals.

All state lives in the same SQLite WAL database as the epoch pointer so receipt
persistence and epoch switching share the ``BEGIN IMMEDIATE`` serialization story.
The service is deliberately free of search orchestration: the pipeline owns ranking
and calls this service to persist receipts, drive the trial lifecycle, and read the
durable intake/tombstone journals used for crash recovery replay.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from silo_hopper_index.spout_berth_search.contracts import BerthSearchResult
from silo_hopper_index.wal_engine import WalStorageEngine

from .contracts import (
    RECEIPT_ACTIVE,
    RECEIPT_VOIDED,
    STAGE_PUBLISHED,
    TRIAL_READY,
    TRIAL_REVIEWED,
    TRIAL_VOID_PENDING,
    DispatchReceiptError,
    SearchReceipt,
    TrialRecord,
    TrialNotFoundError,
    ReceiptNotFoundError,
    compute_rank_signature,
    new_receipt_id,
    new_trial_id,
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


_RECEIPT_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS search_receipts (
    receipt_id TEXT PRIMARY KEY,
    stage TEXT NOT NULL,
    stage_label TEXT NOT NULL,
    query_id TEXT NOT NULL,
    trial_id TEXT,
    epoch_id INTEGER NOT NULL,
    generation TEXT NOT NULL,
    epoch_status TEXT NOT NULL DEFAULT '',
    policy_version TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    committed INTEGER NOT NULL,
    query_json TEXT NOT NULL,
    search_status TEXT NOT NULL,
    ranked_ids_json TEXT NOT NULL,
    rank_signature TEXT NOT NULL,
    hits_json TEXT NOT NULL,
    excluded_json TEXT NOT NULL,
    receipt_status TEXT NOT NULL,
    source TEXT NOT NULL,
    created_at TEXT NOT NULL,
    superseded_by TEXT
);
CREATE INDEX IF NOT EXISTS idx_search_receipts_stage_trial
    ON search_receipts(stage, trial_id);
CREATE INDEX IF NOT EXISTS idx_search_receipts_epoch
    ON search_receipts(epoch_id);
CREATE INDEX IF NOT EXISTS idx_search_receipts_query
    ON search_receipts(query_id);

CREATE TABLE IF NOT EXISTS trial_schedules (
    trial_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    query_json TEXT NOT NULL,
    status TEXT NOT NULL,
    current_receipt_id TEXT,
    checked_receipt_id TEXT,
    reviewer TEXT,
    reviewed_at TEXT,
    void_reason TEXT,
    impact_json TEXT,
    receipt_ids_json TEXT NOT NULL,
    reschedule_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS intake_event_journal (
    event_id TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    batch_id TEXT NOT NULL,
    record_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_intake_journal_epoch ON intake_event_journal(epoch_id);

CREATE TABLE IF NOT EXISTS abort_tombstone_journal (
    tombstone_id TEXT PRIMARY KEY,
    hopper_id TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    severity TEXT NOT NULL,
    revoked_epoch INTEGER NOT NULL,
    window_start INTEGER NOT NULL,
    window_end INTEGER NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    cleared INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS policy_state (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    policy_json TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    config_hash TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


class DispatchReceiptService:
    """Persists search receipts and trial governance state in SQLite WAL."""

    def __init__(self, wal_engine: WalStorageEngine) -> None:
        self._wal = wal_engine
        conn = self._wal.connect()
        try:
            conn.executescript(_RECEIPT_SCHEMA_SQL)
        finally:
            conn.close()

    # ------------------------------------------------------------------ receipts

    def make_receipt(
        self,
        *,
        stage: str,
        query_id: str,
        query: Mapping[str, Any],
        search_result: BerthSearchResult,
        policy_version: str,
        trial_id: Optional[str] = None,
        epoch_status: str = "",
        committed: Optional[bool] = None,
        source: str = "SEARCH",
        receipt_id: Optional[str] = None,
        created_at: Optional[str] = None,
    ) -> SearchReceipt:
        """Build a SearchReceipt from a deterministic BerthSearchResult."""
        if committed is None:
            committed = stage == STAGE_PUBLISHED
        ranked: Tuple[str, ...] = tuple(h.hopper_id for h in search_result.hits)
        signature = compute_rank_signature(
            stage,
            search_result.epoch_id,
            search_result.config_hash,
            [(h.hopper_id, h.rrf_score) for h in search_result.hits],
        )
        return SearchReceipt(
            receipt_id=receipt_id or new_receipt_id(stage),
            stage=stage,
            query_id=query_id or search_result.query_id,
            epoch_id=int(search_result.epoch_id),
            generation=f"EPOCH#{int(search_result.epoch_id)}",
            policy_version=str(policy_version),
            config_hash=str(search_result.config_hash),
            query=dict(query),
            search_status=search_result.status,
            ranked_hopper_ids=ranked,
            rank_signature=signature,
            hits=tuple(h.to_dict() for h in search_result.hits),
            excluded=tuple(
                e.to_dict() if hasattr(e, "to_dict")
                else {
                    "hopper_id": getattr(e, "hopper_id", "*"),
                    "reason_code": getattr(e, "reason_code", ""),
                    "detail": getattr(e, "detail", ""),
                }
                for e in search_result.excluded
            ),
            trial_id=trial_id,
            epoch_status=epoch_status,
            committed=bool(committed),
            receipt_status=RECEIPT_ACTIVE,
            source=source,
            created_at=created_at or _utc_now_iso(),
        )

    @staticmethod
    def signature_for_result(stage: str, search_result: BerthSearchResult) -> str:
        """Recompute the rank signature for a fresh search result."""
        return compute_rank_signature(
            stage,
            search_result.epoch_id,
            search_result.config_hash,
            [(h.hopper_id, h.rrf_score) for h in search_result.hits],
        )

    def persist_receipt(self, receipt: SearchReceipt) -> SearchReceipt:
        """Insert a receipt row (receipt ids are unique)."""
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO search_receipts (
                    receipt_id, stage, stage_label, query_id, trial_id, epoch_id,
                    generation, epoch_status, policy_version, config_hash, committed,
                    query_json, search_status, ranked_ids_json, rank_signature,
                    hits_json, excluded_json, receipt_status, source, created_at,
                    superseded_by
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.stage,
                    receipt.stage_label,
                    receipt.query_id,
                    receipt.trial_id,
                    receipt.epoch_id,
                    receipt.generation,
                    receipt.epoch_status,
                    receipt.policy_version,
                    receipt.config_hash,
                    1 if receipt.committed else 0,
                    json.dumps(receipt.query, sort_keys=True, ensure_ascii=False),
                    receipt.search_status,
                    json.dumps(list(receipt.ranked_hopper_ids), ensure_ascii=False),
                    receipt.rank_signature,
                    json.dumps(list(receipt.hits), sort_keys=True, ensure_ascii=False),
                    json.dumps(list(receipt.excluded), sort_keys=True, ensure_ascii=False),
                    receipt.receipt_status,
                    receipt.source,
                    receipt.created_at,
                    receipt.superseded_by,
                ),
            )
        return receipt

    def get_receipt(self, receipt_id: str) -> SearchReceipt:
        """Load a single receipt by id."""
        conn = self._wal.connect()
        try:
            row = conn.execute(
                "SELECT * FROM search_receipts WHERE receipt_id = ?", (receipt_id,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise ReceiptNotFoundError(receipt_id)
        return self._receipt_from_row(row)

    def list_receipts(
        self,
        *,
        stage: Optional[str] = None,
        trial_id: Optional[str] = None,
        query_id: Optional[str] = None,
        status: Optional[str] = None,
        limit: int = 500,
    ) -> Tuple[SearchReceipt, ...]:
        """List receipts newest-first with optional filters."""
        clauses: List[str] = []
        params: List[Any] = []
        if stage is not None:
            clauses.append("stage = ?")
            params.append(stage)
        if trial_id is not None:
            clauses.append("trial_id = ?")
            params.append(trial_id)
        if query_id is not None:
            clauses.append("query_id = ?")
            params.append(query_id)
        if status is not None:
            clauses.append("receipt_status = ?")
            params.append(status)
        sql = "SELECT * FROM search_receipts"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY rowid DESC LIMIT ?"
        params.append(max(1, int(limit)))
        conn = self._wal.connect()
        try:
            rows = conn.execute(sql, params).fetchall()
        finally:
            conn.close()
        return tuple(self._receipt_from_row(r) for r in reversed(rows))

    def latest_published_receipts_by_query(
        self, epoch_id: Optional[int] = None
    ) -> Dict[str, SearchReceipt]:
        """Return the newest ACTIVE-ish PUBLISHED receipt per query for an epoch.

        Used by outage recovery: these persisted receipts are the authoritative
        pre-outage recall lists for the currently published generation.
        """
        sql = (
            "SELECT * FROM search_receipts WHERE stage = ? AND receipt_status = ?"
        )
        params: List[Any] = [STAGE_PUBLISHED, RECEIPT_ACTIVE]
        if epoch_id is not None:
            sql += " AND epoch_id = ?"
            params.append(int(epoch_id))
        sql += " ORDER BY rowid ASC"
        conn = self._wal.connect()
        try:
            rows = conn.execute(sql, params).fetchall()
        finally:
            conn.close()
        latest: Dict[str, SearchReceipt] = {}
        for row in rows:
            receipt = self._receipt_from_row(row)
            latest[receipt.query_id] = receipt
        return latest

    def mark_receipt_status(
        self,
        receipt_id: str,
        status: str,
        *,
        superseded_by: Optional[str] = None,
    ) -> None:
        """Update a receipt lifecycle status (ACTIVE/SUPERSEDED/VOIDED)."""
        with self._wal.immediate_tx() as conn:
            conn.execute(
                "UPDATE search_receipts SET receipt_status = ?, superseded_by = COALESCE(?, superseded_by) "
                "WHERE receipt_id = ?",
                (status, superseded_by, receipt_id),
            )

    def _receipt_from_row(self, row: Any) -> SearchReceipt:
        return SearchReceipt(
            receipt_id=row["receipt_id"],
            stage=row["stage"],
            query_id=row["query_id"],
            epoch_id=int(row["epoch_id"]),
            generation=row["generation"],
            policy_version=row["policy_version"],
            config_hash=row["config_hash"],
            query=json.loads(row["query_json"]),
            search_status=row["search_status"],
            ranked_hopper_ids=tuple(json.loads(row["ranked_ids_json"])),
            rank_signature=row["rank_signature"],
            hits=tuple(json.loads(row["hits_json"])),
            excluded=tuple(json.loads(row["excluded_json"])),
            trial_id=row["trial_id"],
            stage_label=row["stage_label"],
            epoch_status=row["epoch_status"] or "",
            committed=bool(row["committed"]),
            receipt_status=row["receipt_status"],
            source=row["source"],
            created_at=row["created_at"],
            superseded_by=row["superseded_by"],
        )

    # ------------------------------------------------------------- trial registry

    def register_trial(
        self,
        *,
        trial_id: Optional[str] = None,
        name: str,
        epoch_id: int,
        query: Mapping[str, Any],
        status: str = TRIAL_READY,
    ) -> TrialRecord:
        """Create or fetch a trial schedule row."""
        tid = trial_id or new_trial_id()
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            existing = conn.execute(
                "SELECT trial_id FROM trial_schedules WHERE trial_id = ?", (tid,)
            ).fetchone()
            if existing is None:
                conn.execute(
                    """
                    INSERT INTO trial_schedules (
                        trial_id, name, epoch_id, query_json, status,
                        current_receipt_id, checked_receipt_id, reviewer, reviewed_at,
                        void_reason, impact_json, receipt_ids_json, reschedule_count,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, NULL, '[]', 0, ?, ?)
                    """,
                    (
                        tid,
                        name,
                        int(epoch_id),
                        json.dumps(dict(query), sort_keys=True, ensure_ascii=False),
                        status,
                        now,
                        now,
                    ),
                )
        return self.get_trial(tid)

    def get_trial(self, trial_id: str) -> TrialRecord:
        """Load a trial schedule by id."""
        conn = self._wal.connect()
        try:
            row = conn.execute(
                "SELECT * FROM trial_schedules WHERE trial_id = ?", (trial_id,)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise TrialNotFoundError(trial_id)
        return self._trial_from_row(row)

    def list_trials(self, *, status: Optional[str] = None) -> Tuple[TrialRecord, ...]:
        """List all trial schedules ordered by creation."""
        conn = self._wal.connect()
        try:
            if status is None:
                rows = conn.execute(
                    "SELECT * FROM trial_schedules ORDER BY rowid ASC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM trial_schedules WHERE status = ? ORDER BY rowid ASC",
                    (status,),
                ).fetchall()
        finally:
            conn.close()
        return tuple(self._trial_from_row(r) for r in rows)

    def due_trials(self) -> Tuple[TrialRecord, ...]:
        """Return trials waiting on system recompute or post-void reschedule."""
        from .contracts import TRIAL_DUE_STATUSES

        placeholders = ",".join("?" for _ in TRIAL_DUE_STATUSES)
        conn = self._wal.connect()
        try:
            rows = conn.execute(
                f"SELECT * FROM trial_schedules WHERE status IN ({placeholders}) ORDER BY rowid ASC",
                tuple(TRIAL_DUE_STATUSES),
            ).fetchall()
        finally:
            conn.close()
        return tuple(self._trial_from_row(r) for r in rows)

    def attach_receipt(
        self,
        trial_id: str,
        receipt_id: str,
        *,
        status: str = TRIAL_READY,
    ) -> TrialRecord:
        """Link a freshly computed receipt to a trial and mark it ready."""
        trial = self.get_trial(trial_id)
        receipt_ids = list(trial.receipt_ids)
        if receipt_id not in receipt_ids:
            receipt_ids.append(receipt_id)
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                UPDATE trial_schedules
                SET current_receipt_id = ?, receipt_ids_json = ?, status = ?,
                    updated_at = ?
                WHERE trial_id = ?
                """,
                (
                    receipt_id,
                    json.dumps(receipt_ids, ensure_ascii=False),
                    status,
                    now,
                    trial_id,
                ),
            )
        return self.get_trial(trial_id)

    def mark_trial_reviewed(
        self,
        trial_id: str,
        *,
        reviewer: str,
        receipt_id: Optional[str] = None,
    ) -> TrialRecord:
        """Record that a dispatcher checked (核过) the current/specified receipt."""
        trial = self.get_trial(trial_id)
        checked_id = receipt_id or trial.current_receipt_id
        if not checked_id:
            raise DispatchReceiptError(f"ERR_TRIAL_NO_RECEIPT: {trial_id}")
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                UPDATE trial_schedules
                SET status = ?, checked_receipt_id = ?, reviewer = ?, reviewed_at = ?,
                    updated_at = ?
                WHERE trial_id = ?
                """,
                (TRIAL_REVIEWED, checked_id, str(reviewer), now, now, trial_id),
            )
        return self.get_trial(trial_id)

    def mark_trial_voided(self, trial_id: str, reason: str) -> TrialRecord:
        """Mark a checked trial result voided (作废) and queue reschedule."""
        trial = self.get_trial(trial_id)
        voided_receipt = trial.checked_receipt_id or trial.current_receipt_id
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            if voided_receipt:
                conn.execute(
                    "UPDATE search_receipts SET receipt_status = ? WHERE receipt_id = ?",
                    (RECEIPT_VOIDED, voided_receipt),
                )
            conn.execute(
                """
                UPDATE trial_schedules
                SET status = ?, void_reason = ?, updated_at = ?
                WHERE trial_id = ?
                """,
                (TRIAL_VOID_PENDING, str(reason), now, trial_id),
            )
        return self.get_trial(trial_id)

    def complete_reschedule(
        self,
        trial_id: str,
        new_receipt_id: str,
        *,
        status: str = TRIAL_READY,
    ) -> TrialRecord:
        """Attach a rescheduled receipt, bump the reschedule counter, clear void queue."""
        trial = self.get_trial(trial_id)
        receipt_ids = list(trial.receipt_ids)
        if new_receipt_id not in receipt_ids:
            receipt_ids.append(new_receipt_id)
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                UPDATE trial_schedules
                SET current_receipt_id = ?, receipt_ids_json = ?, status = ?,
                    void_reason = NULL, reschedule_count = reschedule_count + 1,
                    updated_at = ?
                WHERE trial_id = ?
                """,
                (
                    new_receipt_id,
                    json.dumps(receipt_ids, ensure_ascii=False),
                    status,
                    now,
                    trial_id,
                ),
            )
        return self.get_trial(trial_id)

    def save_trial_impact(self, trial_id: str, impact: Mapping[str, Any]) -> None:
        """Persist the latest system impact decision on a trial."""
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                "UPDATE trial_schedules SET impact_json = ?, updated_at = ? WHERE trial_id = ?",
                (json.dumps(dict(impact), sort_keys=True, ensure_ascii=False), now, trial_id),
            )

    def mark_trial_status(self, trial_id: str, status: str) -> TrialRecord:
        """Set an arbitrary lifecycle status (e.g. NEEDS_RECOMPUTE/BLOCKED)."""
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                "UPDATE trial_schedules SET status = ?, updated_at = ? WHERE trial_id = ?",
                (status, now, trial_id),
            )
        return self.get_trial(trial_id)

    def _trial_from_row(self, row: Any) -> TrialRecord:
        return TrialRecord(
            trial_id=row["trial_id"],
            name=row["name"],
            epoch_id=int(row["epoch_id"]),
            query=json.loads(row["query_json"]),
            status=row["status"],
            current_receipt_id=row["current_receipt_id"],
            checked_receipt_id=row["checked_receipt_id"],
            reviewer=row["reviewer"],
            reviewed_at=row["reviewed_at"],
            void_reason=row["void_reason"],
            impact=json.loads(row["impact_json"]) if row["impact_json"] else None,
            receipt_ids=tuple(json.loads(row["receipt_ids_json"])),
            reschedule_count=int(row["reschedule_count"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
        )

    # ------------------------------------------------------------- recovery journals

    def append_intake_journal(
        self,
        *,
        epoch_id: int,
        batch_id: str,
        records: Sequence[Any],
    ) -> int:
        """Durably append normalized delta records for an epoch (idempotent by event_id)."""
        now = _utc_now_iso()
        appended = 0
        with self._wal.immediate_tx() as conn:
            for record in records:
                payload = record.to_dict() if hasattr(record, "to_dict") else dict(record)
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO intake_event_journal
                        (event_id, epoch_id, batch_id, record_json, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        str(payload["event_id"]),
                        int(epoch_id),
                        batch_id,
                        json.dumps(payload, sort_keys=True, ensure_ascii=False),
                        now,
                    ),
                )
                appended += int(cur.rowcount or 0)
        return appended

    def load_intake_journal(self) -> Tuple[Tuple[int, Dict[str, Any]], ...]:
        """Return journal rows as (epoch_id, record_dict) in original append order."""
        conn = self._wal.connect()
        try:
            rows = conn.execute(
                "SELECT epoch_id, record_json FROM intake_event_journal ORDER BY rowid ASC"
            ).fetchall()
        finally:
            conn.close()
        return tuple((int(r["epoch_id"]), json.loads(r["record_json"])) for r in rows)

    def count_intake_journal(self) -> int:
        conn = self._wal.connect()
        try:
            return int(conn.execute("SELECT COUNT(*) AS c FROM intake_event_journal").fetchone()["c"])
        finally:
            conn.close()

    def record_tombstone_journal(self, entry: Any) -> None:
        """Upsert a clog tombstone into the recovery journal."""
        data = entry.to_dict() if hasattr(entry, "to_dict") else dict(entry)
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO abort_tombstone_journal (
                    tombstone_id, hopper_id, reason_code, severity, revoked_epoch,
                    window_start, window_end, note, cleared, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(tombstone_id) DO UPDATE SET
                    hopper_id=excluded.hopper_id, reason_code=excluded.reason_code,
                    severity=excluded.severity, revoked_epoch=excluded.revoked_epoch,
                    window_start=excluded.window_start, window_end=excluded.window_end,
                    note=excluded.note, cleared=excluded.cleared, updated_at=excluded.updated_at
                """,
                (
                    data["tombstone_id"],
                    data["hopper_id"],
                    data["reason_code"],
                    data["severity"],
                    int(data["revoked_epoch"]),
                    int(data["window_start"]),
                    int(data["window_end"]),
                    data.get("note", ""),
                    1 if data.get("cleared") else 0,
                    now,
                    now,
                ),
            )

    def mark_tombstones_cleared(self, epoch_id: int) -> int:
        """Mark all tombstones scoped to an epoch as cleared in the journal."""
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            cur = conn.execute(
                "UPDATE abort_tombstone_journal SET cleared = 1, updated_at = ? "
                "WHERE revoked_epoch = ? AND cleared = 0",
                (now, int(epoch_id)),
            )
            return int(cur.rowcount or 0)

    def load_tombstone_journal(self) -> Tuple[Dict[str, Any], ...]:
        """Return all persisted tombstone rows for replay."""
        conn = self._wal.connect()
        try:
            rows = conn.execute(
                "SELECT * FROM abort_tombstone_journal ORDER BY rowid ASC"
            ).fetchall()
        finally:
            conn.close()
        return tuple(
            {
                "tombstone_id": r["tombstone_id"],
                "hopper_id": r["hopper_id"],
                "reason_code": r["reason_code"],
                "severity": r["severity"],
                "revoked_epoch": int(r["revoked_epoch"]),
                "window_start": int(r["window_start"]),
                "window_end": int(r["window_end"]),
                "note": r["note"] or "",
                "cleared": bool(r["cleared"]),
            }
            for r in rows
        )

    def count_tombstone_journal(self) -> int:
        conn = self._wal.connect()
        try:
            return int(
                conn.execute("SELECT COUNT(*) AS c FROM abort_tombstone_journal").fetchone()["c"]
            )
        finally:
            conn.close()

    # ------------------------------------------------------------- policy generation

    def save_policy_state(
        self,
        policy_dict: Mapping[str, Any],
        *,
        policy_version: str,
        config_hash: str,
    ) -> None:
        """Durably persist the active moisture-rule policy generation for restart recovery."""
        now = _utc_now_iso()
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO policy_state (id, policy_json, policy_version, config_hash, updated_at)
                VALUES (1, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    policy_json = excluded.policy_json,
                    policy_version = excluded.policy_version,
                    config_hash = excluded.config_hash,
                    updated_at = excluded.updated_at
                """,
                (
                    json.dumps(dict(policy_dict), sort_keys=True, ensure_ascii=False),
                    str(policy_version),
                    str(config_hash),
                    now,
                ),
            )

    def load_policy_state(self) -> Optional[Tuple[Dict[str, Any], str, str]]:
        """Return the persisted active policy (dict, version, hash), or None."""
        conn = self._wal.connect()
        try:
            row = conn.execute(
                "SELECT policy_json, policy_version, config_hash FROM policy_state WHERE id = 1"
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            return None
        return json.loads(row["policy_json"]), row["policy_version"], row["config_hash"]
