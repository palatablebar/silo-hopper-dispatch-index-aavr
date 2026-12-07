"""Audit ledger persistence and atomic os.replace JSON voucher exporter."""

from __future__ import annotations

import json
import os
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, List, Mapping, Optional, Tuple

from silo_hopper_index.wal_engine import WalStorageEngine

from .contracts import LedgerExportReceipt, LedgerVoucher, VoucherType


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class SiloIndexLedgerService:
    """Records epoch publish/abort/rollback vouchers and exports atomic JSON snapshots."""

    def __init__(self, wal_engine: WalStorageEngine, active_config_hash: str = "default-cfg") -> None:
        self._wal = wal_engine
        self._active_config_hash = active_config_hash
        self._superseded_hashes: List[str] = []

    @property
    def active_config_hash(self) -> str:
        """Return currently active ledger config_hash."""
        return self._active_config_hash

    def bind_active_config_hash(self, config_hash: str) -> None:
        """Rebind the in-memory active hash after restart from persisted policy state."""
        self._active_config_hash = str(config_hash)

    @property
    def superseded_hashes(self) -> Tuple[str, ...]:
        """Return historical config_hashes invalidated by upstream policy/epoch changes."""
        return tuple(self._superseded_hashes)

    def invalidate_on_config_change(self, new_config_hash: str, epoch_id: int) -> int:
        """Mark prior-config active vouchers as SUPERSEDED and record invalidation voucher."""
        old_hash = self._active_config_hash
        if old_hash == new_config_hash:
            return 0
        self._active_config_hash = new_config_hash
        if old_hash not in self._superseded_hashes:
            self._superseded_hashes.append(old_hash)

        with self._wal.immediate_tx() as conn:
            cur = conn.execute(
                """
                UPDATE ledger_vouchers
                SET status = 'SUPERSEDED'
                WHERE config_hash != ? AND status = 'ACTIVE'
                """,
                (new_config_hash,),
            )
            superseded_rows = int(cur.rowcount or 0)

        self.record_voucher(
            voucher_type="CONFIG_INVALIDATION",
            epoch_id=epoch_id,
            from_epoch_id=epoch_id,
            config_hash=new_config_hash,
            version_seq=0,
            payload={
                "old_config_hash": old_hash,
                "new_config_hash": new_config_hash,
                "superseded_rows": superseded_rows,
            },
        )
        return superseded_rows

    def record_voucher(
        self,
        voucher_type: VoucherType,
        epoch_id: int,
        from_epoch_id: int,
        config_hash: str,
        version_seq: int,
        payload: Optional[Mapping[str, Any]] = None,
    ) -> LedgerVoucher:
        """Persist a new audit voucher inside a SQLite BEGIN IMMEDIATE transaction."""
        voucher_id = f"VCH-{voucher_type[:4]}-{uuid.uuid4().hex[:10].upper()}"
        created_at = _utc_now_iso()
        body = dict(payload or {})
        payload_json = json.dumps(body, sort_keys=True, ensure_ascii=False)
        with self._wal.immediate_tx() as conn:
            conn.execute(
                """
                INSERT INTO ledger_vouchers (
                    voucher_id, voucher_type, epoch_id, from_epoch_id,
                    config_hash, version_seq, status, payload_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'ACTIVE', ?, ?)
                """,
                (
                    voucher_id,
                    voucher_type,
                    epoch_id,
                    from_epoch_id,
                    config_hash,
                    version_seq,
                    payload_json,
                    created_at,
                ),
            )
        return LedgerVoucher(
            voucher_id=voucher_id,
            voucher_type=voucher_type,
            epoch_id=epoch_id,
            from_epoch_id=from_epoch_id,
            config_hash=config_hash,
            version_seq=version_seq,
            status="ACTIVE",
            created_at=created_at,
            payload=body,
        )

    def list_vouchers(self, only_active: bool = False) -> Tuple[LedgerVoucher, ...]:
        """Query persisted vouchers ordered chronologically."""
        conn = self._wal.connect()
        try:
            sql = (
                "SELECT voucher_id, voucher_type, epoch_id, from_epoch_id, config_hash, "
                "version_seq, status, payload_json, created_at "
                "FROM ledger_vouchers"
            )
            if only_active:
                sql += " WHERE status = 'ACTIVE'"
            sql += " ORDER BY rowid ASC"
            rows = conn.execute(sql).fetchall()
            out: List[LedgerVoucher] = []
            for row in rows:
                v_type: VoucherType = row["voucher_type"]
                out.append(
                    LedgerVoucher(
                        voucher_id=row["voucher_id"],
                        voucher_type=v_type,
                        epoch_id=int(row["epoch_id"]),
                        from_epoch_id=int(row["from_epoch_id"]),
                        config_hash=row["config_hash"],
                        version_seq=int(row["version_seq"]),
                        status=row["status"],
                        created_at=row["created_at"],
                        payload=json.loads(row["payload_json"]),
                    )
                )
            return tuple(out)
        finally:
            conn.close()

    def export_json_atomic(self, target_path: str | Path, only_active: bool = False) -> LedgerExportReceipt:
        """Atomically export ledger vouchers to JSON using temp write + fsync + os.replace."""
        dest = Path(target_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        vouchers = self.list_vouchers(only_active=only_active)
        superseded_count = sum(1 for v in vouchers if v.status == "SUPERSEDED")
        document = {
            "exported_at": _utc_now_iso(),
            "active_config_hash": self._active_config_hash,
            "voucher_count": len(vouchers),
            "superseded_count": superseded_count,
            "vouchers": [v.to_dict() for v in vouchers],
        }
        serialized = json.dumps(document, indent=2, ensure_ascii=False) + "\n"
        encoded = serialized.encode("utf-8")

        tmp_name = f".{dest.name}.tmp.{os.getpid()}.{threading.get_ident()}"
        tmp_path = dest.parent / tmp_name
        try:
            with open(tmp_path, "wb") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_path, dest)
        finally:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)

        return LedgerExportReceipt(
            export_path=str(dest),
            voucher_count=len(vouchers),
            active_config_hash=self._active_config_hash,
            bytes_written=len(encoded),
            superseded_count=superseded_count,
            voucher_ids=tuple(v.voucher_id for v in vouchers),
        )
