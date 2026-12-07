"""Contracts for loading-search receipts, trial-schedule governance, and outage recovery.

The business invariants encoded here map to the dispatch receipt rules:

* Every retrieval is emitted as a ``SearchReceipt`` that explicitly states whether it
  was produced for a ``TRIAL`` (试排) or a ``PUBLISHED`` (已发布档期) generation and
  records the exact ``epoch_id`` / generation label and moisture-rule generation
  (``policy_version`` + ``config_hash``) that produced the ranking.
* Trial schedules live through a small lifecycle (READY -> REVIEWED ->
  NEEDS_RECOMPUTE / VOID_PENDING_RESCHEDULE -> READY) so a checked result that is
  voided before shift handover is forced through a fresh reschedule.
* Moisture-rule updates produce system-made per-trial impact decisions; only trials
  whose candidate tiers/ranking can actually change are recomputed.
* Published receipts are persisted atomically in SQLite so a service outage can be
  recovered by deterministic replay plus signature verification.
"""

from __future__ import annotations

import hashlib
import json
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, Mapping, Optional, Sequence, Tuple

# --- Receipt schedule stage (试排 vs 已发布档期) ---------------------------

STAGE_TRIAL = "TRIAL"
STAGE_PUBLISHED = "PUBLISHED"

STAGE_LABELS: Dict[str, str] = {
    STAGE_TRIAL: "试排",
    STAGE_PUBLISHED: "已发布档期",
}

# --- Trial lifecycle statuses ----------------------------------------------

TRIAL_READY = "READY"  # current receipt computed under the active rule generation
TRIAL_REVIEWED = "REVIEWED"  # 交班前已由调度员核过某张回执
TRIAL_NEEDS_RECOMPUTE = "NEEDS_RECOMPUTE"  # 规则更新后系统判定需要重算
TRIAL_VOID_PENDING = "VOID_PENDING_RESCHEDULE"  # 核过结果作废，等待重排
TRIAL_BLOCKED_ROLLED_BACK = "BLOCKED_ROLLED_BACK"  # 绑定世代已回滚，禁止重算/入榜

TRIAL_DUE_STATUSES: Tuple[str, ...] = (
    TRIAL_NEEDS_RECOMPUTE,
    TRIAL_VOID_PENDING,
)

# --- Receipt row statuses ---------------------------------------------------

RECEIPT_ACTIVE = "ACTIVE"
RECEIPT_SUPERSEDED = "SUPERSEDED"
RECEIPT_VOIDED = "VOIDED"

# --- Impact decision codes (the system judges, it does not blind-recompute) --

DECISION_RECOMPUTE_TIER_CHANGE = "RECOMPUTE_MOISTURE_TIER_CHANGE"
DECISION_RECOMPUTE_RANKING_CONFIG = "RECOMPUTE_RANKING_CONFIG_CHANGE"
DECISION_NO_IMPACT = "NO_MOISTURE_IMPACT"
DECISION_BLOCKED_ROLLED_BACK = "BLOCKED_ROLLED_BACK_EPOCH"

# --- Receipt sources ---------------------------------------------------------

SOURCE_ONLINE_SEARCH = "ONLINE_SEARCH"
SOURCE_TRIAL_RUN = "TRIAL_RUN"
SOURCE_RULE_UPDATE_RECOMPUTE = "POLICY_RULE_UPDATE"
SOURCE_RESCHEDULE = "TRIAL_RESCHEDULE"
SOURCE_RECOVERY = "RECOVERY_REPLAY"


class DispatchReceiptError(RuntimeError):
    """Base error for receipt/trial governance operations."""


class TrialNotFoundError(DispatchReceiptError):
    """Raised when a trial schedule id is unknown."""

    def __init__(self, trial_id: str) -> None:
        self.trial_id = trial_id
        super().__init__(f"ERR_TRIAL_NOT_FOUND: {trial_id}")


class ReceiptNotFoundError(DispatchReceiptError):
    """Raised when a receipt id is unknown."""

    def __init__(self, receipt_id: str) -> None:
        self.receipt_id = receipt_id
        super().__init__(f"ERR_RECEIPT_NOT_FOUND: {receipt_id}")


class TrialEpochRolledBackError(DispatchReceiptError):
    """Raised when a trial/recall is bound to a generation that was rolled back."""

    def __init__(self, trial_id: str, epoch_id: int, note: str = "") -> None:
        self.trial_id = trial_id
        self.epoch_id = epoch_id
        detail = f" ({note})" if note else ""
        super().__init__(
            f"ERR_EPOCH_ROLLED_BACK: trial={trial_id} epoch_id={epoch_id}{detail}; "
            "rolled-back schedules must not re-enter recall"
        )


def new_receipt_id(stage: str) -> str:
    """Generate a human-prefixed receipt identifier."""
    prefix = "RCP-PUB" if stage == STAGE_PUBLISHED else "RCP-TRL"
    return f"{prefix}-{uuid.uuid4().hex[:12].upper()}"


def new_trial_id() -> str:
    """Generate a trial schedule identifier."""
    return f"TRL-{uuid.uuid4().hex[:10].upper()}"


def compute_rank_signature(
    stage: str,
    epoch_id: int,
    config_hash: str,
    ranked: Sequence[Tuple[str, float]],
) -> str:
    """Deterministic digest over stage, generation, rule hash, order and RRF scores.

    Scores are rounded to 8 decimals (the same precision exported in hit dicts) so
    cross-process replay of the same deterministic pipeline yields equal signatures.
    """
    view = [
        [str(hopper_id).upper(), round(float(score), 8)]
        for hopper_id, score in ranked
    ]
    canonical = json.dumps(
        {
            "stage": stage,
            "epoch_id": int(epoch_id),
            "config_hash": config_hash,
            "rank": view,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:24]


@dataclass(frozen=True)
class SearchReceipt:
    """Immutable-ish retrieval receipt carrying stage, generation and rank signature."""

    receipt_id: str
    stage: str
    query_id: str
    epoch_id: int
    generation: str
    policy_version: str
    config_hash: str
    query: Dict[str, Any]
    search_status: str
    ranked_hopper_ids: Tuple[str, ...]
    rank_signature: str
    hits: Tuple[Dict[str, Any], ...] = field(default_factory=tuple)
    excluded: Tuple[Dict[str, Any], ...] = field(default_factory=tuple)
    trial_id: Optional[str] = None
    stage_label: str = ""
    epoch_status: str = ""
    committed: bool = True
    receipt_status: str = RECEIPT_ACTIVE
    source: str = SOURCE_ONLINE_SEARCH
    created_at: str = ""
    superseded_by: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.stage_label:
            object.__setattr__(self, "stage_label", STAGE_LABELS.get(self.stage, self.stage))
        if not self.generation:
            object.__setattr__(self, "generation", f"EPOCH#{self.epoch_id}")

    def rank_list(self) -> list[str]:
        """Return the ordered recalled hopper ids."""
        return list(self.ranked_hopper_ids)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize the receipt for JSON responses, ledger export and persistence."""
        return {
            "receipt_id": self.receipt_id,
            "stage": self.stage,
            "stage_label": self.stage_label,
            "schedule_kind": self.stage,  # explicit alias for callers using Chinese spec wording
            "query_id": self.query_id,
            "trial_id": self.trial_id,
            "epoch_id": self.epoch_id,
            "generation": self.generation,
            "generation_label": f"第 {self.epoch_id} 代档期索引",
            "epoch_status": self.epoch_status,
            "policy_version": self.policy_version,
            "moisture_rule_generation": self.policy_version,
            "config_hash": self.config_hash,
            "committed": self.committed,
            "query": dict(self.query),
            "search_status": self.search_status,
            "ranked_hopper_ids": list(self.ranked_hopper_ids),
            "rank_signature": self.rank_signature,
            "hit_count": len(self.ranked_hopper_ids),
            "hits": [dict(h) for h in self.hits],
            "excluded": [dict(e) for e in self.excluded],
            "receipt_status": self.receipt_status,
            "source": self.source,
            "created_at": self.created_at,
            "superseded_by": self.superseded_by,
        }


@dataclass(frozen=True)
class TrialRecord:
    """A trial scheduling (试排) object bound to one index generation and one query."""

    trial_id: str
    name: str
    epoch_id: int
    query: Dict[str, Any]
    status: str = TRIAL_READY
    current_receipt_id: Optional[str] = None
    checked_receipt_id: Optional[str] = None
    reviewer: Optional[str] = None
    reviewed_at: Optional[str] = None
    void_reason: Optional[str] = None
    impact: Optional[Dict[str, Any]] = None
    receipt_ids: Tuple[str, ...] = field(default_factory=tuple)
    reschedule_count: int = 0
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> Dict[str, Any]:
        """Serialize trial schedule state."""
        return {
            "trial_id": self.trial_id,
            "name": self.name,
            "stage": STAGE_TRIAL,
            "stage_label": STAGE_LABELS[STAGE_TRIAL],
            "epoch_id": self.epoch_id,
            "generation": f"EPOCH#{self.epoch_id}",
            "query": dict(self.query),
            "status": self.status,
            "status_label": _trial_status_label(self.status),
            "current_receipt_id": self.current_receipt_id,
            "checked_receipt_id": self.checked_receipt_id,
            "reviewer": self.reviewer,
            "reviewed_at": self.reviewed_at,
            "void_reason": self.void_reason,
            "impact": dict(self.impact) if self.impact else None,
            "receipt_ids": list(self.receipt_ids),
            "reschedule_count": self.reschedule_count,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
        }


def _trial_status_label(status: str) -> str:
    return {
        TRIAL_READY: "试排就绪",
        TRIAL_REVIEWED: "交班前已核过",
        TRIAL_NEEDS_RECOMPUTE: "规则更新待重算",
        TRIAL_VOID_PENDING: "结果作废待重排",
        TRIAL_BLOCKED_ROLLED_BACK: "绑定档期已回滚",
    }.get(status, status)


@dataclass(frozen=True)
class TrialImpactDecision:
    """System-made judgment for one trial after a moisture-rule generation change."""

    trial_id: str
    epoch_id: int
    query_id: str
    old_config_hash: str
    new_config_hash: str
    recompute_required: bool
    decision: str
    reason: str
    affected_hopper_ids: Tuple[str, ...] = field(default_factory=tuple)
    tier_changes: Tuple[Dict[str, Any], ...] = field(default_factory=tuple)
    decided_by: str = "system"

    def to_dict(self) -> Dict[str, Any]:
        """Serialize the impact decision."""
        return {
            "trial_id": self.trial_id,
            "epoch_id": self.epoch_id,
            "query_id": self.query_id,
            "old_config_hash": self.old_config_hash,
            "new_config_hash": self.new_config_hash,
            "recompute_required": self.recompute_required,
            "decision": self.decision,
            "reason": self.reason,
            "affected_hopper_ids": list(self.affected_hopper_ids),
            "tier_changes": [dict(c) for c in self.tier_changes],
            "decided_by": self.decided_by,
        }


@dataclass(frozen=True)
class PolicyTrialImpactReport:
    """Aggregate impact analysis for all open trials following a policy update."""

    old_config_hash: str
    new_config_hash: str
    policy_version: str
    decisions: Tuple[TrialImpactDecision, ...] = field(default_factory=tuple)
    recomputed_receipts: Tuple[SearchReceipt, ...] = field(default_factory=tuple)
    generated_at: str = ""

    @property
    def recompute_required_count(self) -> int:
        return sum(1 for d in self.decisions if d.recompute_required)

    @property
    def unaffected_count(self) -> int:
        return sum(1 for d in self.decisions if not d.recompute_required)

    def to_dict(self) -> Dict[str, Any]:
        """Serialize the policy-update trial impact report."""
        return {
            "old_config_hash": self.old_config_hash,
            "new_config_hash": self.new_config_hash,
            "policy_version": self.policy_version,
            "trials_total": len(self.decisions),
            "recompute_required_count": self.recompute_required_count,
            "unaffected_count": self.unaffected_count,
            "decisions": [d.to_dict() for d in self.decisions],
            "recomputed_receipts": [r.to_dict() for r in self.recomputed_receipts],
            "generated_at": self.generated_at,
        }


@dataclass(frozen=True)
class ShiftHandoverReport:
    """Outcome of a shift handover sweep over checked/voided trial results."""

    handover_id: str
    generated_at: str
    reviewer: str
    reviewed_trial_ids: Tuple[str, ...]
    due_trial_ids: Tuple[str, ...]
    rescheduled: Tuple[Dict[str, Any], ...]
    remaining_due_trial_ids: Tuple[str, ...]

    def to_dict(self) -> Dict[str, Any]:
        """Serialize handover report."""
        return {
            "handover_id": self.handover_id,
            "generated_at": self.generated_at,
            "reviewer": self.reviewer,
            "reviewed_trial_count": len(self.reviewed_trial_ids),
            "reviewed_trial_ids": list(self.reviewed_trial_ids),
            "due_trial_count": len(self.due_trial_ids),
            "due_trial_ids": list(self.due_trial_ids),
            "rescheduled_count": len(self.rescheduled),
            "rescheduled": [dict(item) for item in self.rescheduled],
            "remaining_due_trial_ids": list(self.remaining_due_trial_ids),
        }


@dataclass(frozen=True)
class RecoveryCheck:
    """Verification result for one persisted published receipt after outage."""

    query_id: str
    receipt_id: str
    epoch_id: int
    verification: str  # MATCH | MISMATCH | NOT_REPLAYABLE
    expected_rank: Tuple[str, ...]
    actual_rank: Tuple[str, ...]
    rank_signature: str
    detail: str = ""

    def to_dict(self) -> Dict[str, Any]:
        """Serialize recovery check."""
        return {
            "query_id": self.query_id,
            "receipt_id": self.receipt_id,
            "epoch_id": self.epoch_id,
            "verification": self.verification,
            "expected_rank": list(self.expected_rank),
            "actual_rank": list(self.actual_rank),
            "rank_signature": self.rank_signature,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class RecoveryReport:
    """Post-outage recovery report proving published recall is unchanged."""

    recovered_at: str
    db_path: str
    active_epoch_id: int
    version_seq: int
    replay_event_count: int
    replay_tombstone_count: int
    published_receipt_count: int
    verified_count: int
    mismatch_count: int
    snapshot_fallback: bool
    checks: Tuple[RecoveryCheck, ...] = field(default_factory=tuple)
    canonical_receipts: Tuple[SearchReceipt, ...] = field(default_factory=tuple)

    @property
    def consistent(self) -> bool:
        return self.mismatch_count == 0 and (
            self.published_receipt_count == 0 or self.verified_count == self.published_receipt_count
        )

    def to_dict(self) -> Dict[str, Any]:
        """Serialize recovery report."""
        return {
            "recovered_at": self.recovered_at,
            "db_path": self.db_path,
            "active_epoch_id": self.active_epoch_id,
            "version_seq": self.version_seq,
            "replay_event_count": self.replay_event_count,
            "replay_tombstone_count": self.replay_tombstone_count,
            "published_receipt_count": self.published_receipt_count,
            "verified_count": self.verified_count,
            "mismatch_count": self.mismatch_count,
            "snapshot_fallback": self.snapshot_fallback,
            "consistent": self.consistent,
            "checks": [c.to_dict() for c in self.checks],
            "canonical_receipts": [r.to_dict() for r in self.canonical_receipts],
        }
