"""Data contracts for hopper generation pointer control and config_hash propagation."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Tuple


class StaleEpochConflictError(RuntimeError):
    """Raised when an optimistic-lock commit or rollback presents an outdated version_seq."""

    def __init__(self, expected_version: int, actual_version: int, action: str) -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        self.action = action
        super().__init__(
            f"ERR_STALE_EPOCH_VERSION during {action}: "
            f"expected version_seq={expected_version}, actual={actual_version}"
        )


@dataclass(frozen=True)
class EpochRecord:
    """Persisted hopper index generation metadata."""

    epoch_id: int
    parent_epoch_id: int
    status: str
    config_hash: str
    policy_version: str
    upstream_digest: str
    doc_count: int
    note: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize epoch metadata."""
        return {
            "epoch_id": self.epoch_id,
            "parent_epoch_id": self.parent_epoch_id,
            "status": self.status,
            "config_hash": self.config_hash,
            "policy_version": self.policy_version,
            "upstream_digest": self.upstream_digest,
            "doc_count": self.doc_count,
            "note": self.note,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class EpochPointerState:
    """Atomic active generation pointer guarded by monotonic version_seq."""

    pointer_name: str
    active_epoch_id: int
    previous_epoch_id: int
    version_seq: int
    config_hash: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize active epoch pointer state."""
        return {
            "pointer_name": self.pointer_name,
            "active_epoch_id": self.active_epoch_id,
            "previous_epoch_id": self.previous_epoch_id,
            "version_seq": self.version_seq,
            "config_hash": self.config_hash,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class ConfigPropagationReport:
    """Audit summary of downstream invalidations triggered by config_hash change."""

    old_config_hash: str
    new_config_hash: str
    epoch_id: int
    moisture_segments_invalidated: int
    search_queries_evicted: int
    ledger_vouchers_superseded: int
    affected_modules: Tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize downstream cache invalidation report."""
        return {
            "old_config_hash": self.old_config_hash,
            "new_config_hash": self.new_config_hash,
            "epoch_id": self.epoch_id,
            "moisture_segments_invalidated": self.moisture_segments_invalidated,
            "search_queries_evicted": self.search_queries_evicted,
            "ledger_vouchers_superseded": self.ledger_vouchers_superseded,
            "affected_modules": list(self.affected_modules),
        }
