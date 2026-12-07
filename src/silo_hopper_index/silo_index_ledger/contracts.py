"""Data contracts for epoch publish, clog-abort, and rollback vouchers."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, Mapping, Tuple

VoucherType = Literal[
    "EPOCH_PUBLISH",
    "CLOG_ABORT_REVOKE",
    "EPOCH_ROLLBACK",
    "CONFIG_INVALIDATION",
    "TRIAL_RECEIPT",
    "TRIAL_REVIEW",
    "TRIAL_VOID",
    "TRIAL_RESCHEDULE",
    "SHIFT_HANDOVER",
    "POLICY_TRIAL_IMPACT",
    "RECOVERY_RESTORE",
]
VoucherStatus = Literal["ACTIVE", "SUPERSEDED"]


@dataclass(frozen=True)
class LedgerVoucher:
    """Immutable audit voucher persisted in SQLite WAL and exportable as atomic JSON."""

    voucher_id: str
    voucher_type: VoucherType
    epoch_id: int
    from_epoch_id: int
    config_hash: str
    version_seq: int
    status: VoucherStatus
    created_at: str
    payload: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize voucher into JSON-compatible dictionary."""
        return {
            "voucher_id": self.voucher_id,
            "voucher_type": self.voucher_type,
            "epoch_id": self.epoch_id,
            "from_epoch_id": self.from_epoch_id,
            "config_hash": self.config_hash,
            "version_seq": self.version_seq,
            "status": self.status,
            "created_at": self.created_at,
            "payload": dict(self.payload),
        }


@dataclass(frozen=True)
class LedgerExportReceipt:
    """Receipt returned after atomic os.replace JSON voucher export."""

    export_path: str
    voucher_count: int
    active_config_hash: str
    bytes_written: int
    superseded_count: int
    voucher_ids: Tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize export receipt."""
        return {
            "export_path": self.export_path,
            "voucher_count": self.voucher_count,
            "active_config_hash": self.active_config_hash,
            "bytes_written": self.bytes_written,
            "superseded_count": self.superseded_count,
            "voucher_ids": list(self.voucher_ids),
        }
