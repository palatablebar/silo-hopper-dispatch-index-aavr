"""Unit tests for silo_index_ledger subpackage."""

import json
import tempfile
import unittest
from pathlib import Path

from silo_hopper_index.silo_index_ledger import SiloIndexLedgerService
from silo_hopper_index.wal_engine import WalStorageEngine


class TestSiloIndexLedger(unittest.TestCase):
    """Verify ledger voucher persistence, config invalidation, and atomic os.replace JSON export."""

    def test_record_and_list_vouchers_chronologically(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "ledger.sqlite3")
            ledger = SiloIndexLedgerService(wal, active_config_hash="cfg-a")
            v1 = ledger.record_voucher("EPOCH_PUBLISH", 1, 0, "cfg-a", 1, {"doc_count": 4})
            v2 = ledger.record_voucher("CLOG_ABORT_REVOKE", 1, 1, "cfg-a", 1, {"hopper": "S01-H02"})
            v3 = ledger.record_voucher("EPOCH_ROLLBACK", 1, 2, "cfg-a", 2, {"reason": "clog"})
            items = ledger.list_vouchers()
            self.assertEqual([v.voucher_id for v in items], [v1.voucher_id, v2.voucher_id, v3.voucher_id])
            self.assertEqual([v.voucher_type for v in items], ["EPOCH_PUBLISH", "CLOG_ABORT_REVOKE", "EPOCH_ROLLBACK"])

    def test_atomic_json_export_leaves_no_temp_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            wal = WalStorageEngine(tmp_dir / "ledger.sqlite3")
            ledger = SiloIndexLedgerService(wal, active_config_hash="cfg-a")
            ledger.record_voucher("EPOCH_PUBLISH", 2, 1, "cfg-a", 2, {"hopper_count": 6})
            export_path = tmp_dir / "exports" / "vouchers.json"
            receipt = ledger.export_json_atomic(export_path)
            self.assertTrue(export_path.is_file())
            self.assertEqual(receipt.voucher_count, 1)
            self.assertGreater(receipt.bytes_written, 0)
            leftovers = [p.name for p in export_path.parent.iterdir() if ".tmp." in p.name]
            self.assertEqual(leftovers, [])
            parsed = json.loads(export_path.read_text(encoding="utf-8"))
            self.assertEqual(parsed["voucher_count"], 1)
            self.assertEqual(parsed["vouchers"][0]["voucher_type"], "EPOCH_PUBLISH")

    def test_atomic_overwrite_replaces_existing_export_cleanly(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            wal = WalStorageEngine(tmp_dir / "ledger.sqlite3")
            ledger = SiloIndexLedgerService(wal, active_config_hash="cfg-a")
            target = tmp_dir / "vouchers.json"
            ledger.record_voucher("EPOCH_PUBLISH", 1, 0, "cfg-a", 1)
            r1 = ledger.export_json_atomic(target)
            ledger.record_voucher("EPOCH_ROLLBACK", 1, 2, "cfg-a", 2)
            r2 = ledger.export_json_atomic(target)
            self.assertEqual(r1.voucher_count, 1)
            self.assertEqual(r2.voucher_count, 2)
            parsed = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual(len(parsed["vouchers"]), 2)

    def test_config_hash_invalidation_supersedes_old_vouchers(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "ledger.sqlite3")
            ledger = SiloIndexLedgerService(wal, active_config_hash="cfg-v1")
            ledger.record_voucher("EPOCH_PUBLISH", 1, 0, "cfg-v1", 1)
            ledger.record_voucher("CLOG_ABORT_REVOKE", 1, 1, "cfg-v1", 1)

            superseded = ledger.invalidate_on_config_change("cfg-v2", epoch_id=2)
            self.assertEqual(superseded, 2)
            self.assertEqual(ledger.active_config_hash, "cfg-v2")
            self.assertEqual(ledger.superseded_hashes, ("cfg-v1",))

            active_only = ledger.list_vouchers(only_active=True)
            self.assertEqual(len(active_only), 1)
            self.assertEqual(active_only[0].voucher_type, "CONFIG_INVALIDATION")

    def test_same_config_hash_invalidation_is_noop(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "ledger.sqlite3")
            ledger = SiloIndexLedgerService(wal, active_config_hash="cfg-same")
            ledger.record_voucher("EPOCH_PUBLISH", 1, 0, "cfg-same", 1)
            self.assertEqual(ledger.invalidate_on_config_change("cfg-same", epoch_id=1), 0)
            self.assertEqual(len(ledger.list_vouchers()), 1)

    def test_export_only_active_excludes_superseded_rows(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            wal = WalStorageEngine(tmp_dir / "ledger.sqlite3")
            ledger = SiloIndexLedgerService(wal, active_config_hash="cfg-v1")
            ledger.record_voucher("EPOCH_PUBLISH", 1, 0, "cfg-v1", 1)
            ledger.invalidate_on_config_change("cfg-v2", epoch_id=2)
            receipt = ledger.export_json_atomic(tmp_dir / "active.json", only_active=True)
            self.assertEqual(receipt.voucher_count, 1)
            self.assertEqual(receipt.superseded_count, 0)


if __name__ == "__main__":
    unittest.main()
