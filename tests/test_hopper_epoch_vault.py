"""Unit tests for hopper_epoch_vault subpackage."""

import tempfile
import unittest
from pathlib import Path

from silo_hopper_index.hopper_epoch_vault import (
    HopperEpochVaultService,
    StaleEpochConflictError,
    compute_policy_config_hash,
)
from silo_hopper_index.moisture_slot_idx import MoistureIndexPolicy, MoistureSlotIndexService
from silo_hopper_index.silo_index_ledger import SiloIndexLedgerService
from silo_hopper_index.spout_berth_search import BerthSearchQuery, RRFSearchConfig, SpoutBerthSearchService
from silo_hopper_index.clog_abort_revoker import ClogAbortRevokerService
from silo_hopper_index.wal_engine import WalStorageEngine


class TestHopperEpochVault(unittest.TestCase):
    """Verify atomic epoch switching, optimistic locking, and 3-module config_hash propagation."""

    def test_wal_journal_mode_and_bootstrap_epoch_one(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "vault.sqlite3")
            self.assertEqual(wal.journal_mode(), "wal")
            vault = HopperEpochVaultService(wal)
            ptr = vault.bootstrap_epoch_one("cfg-1", "v1", doc_count=4)
            self.assertEqual(ptr.active_epoch_id, 1)
            self.assertEqual(ptr.version_seq, 1)
            # Second bootstrap is idempotent.
            ptr2 = vault.bootstrap_epoch_one("cfg-1", "v1", doc_count=4)
            self.assertEqual(ptr2.version_seq, 1)

    def test_stage_commit_and_rollback_pointer_switch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "vault.sqlite3")
            vault = HopperEpochVaultService(wal)
            vault.bootstrap_epoch_one("cfg-1", "v1", doc_count=4)
            staged = vault.stage_epoch(1, "cfg-1", "v1", "digest-a", doc_count=5)
            self.assertEqual(staged.epoch_id, 2)
            self.assertEqual(staged.status, "STAGED")

            ptr, _ = vault.commit_epoch(2, expected_version=1)
            self.assertEqual(ptr.active_epoch_id, 2)
            self.assertEqual(ptr.previous_epoch_id, 1)
            self.assertEqual(ptr.version_seq, 2)

            rb_ptr, _ = vault.rollback_epoch(expected_version=2, reason="clog_arch_detected")
            self.assertEqual(rb_ptr.active_epoch_id, 1)
            self.assertEqual(rb_ptr.version_seq, 3)
            epochs = {e.epoch_id: e.status for e in vault.list_epochs()}
            self.assertEqual(epochs[2], "ROLLED_BACK")
            self.assertEqual(epochs[1], "COMMITTED")

    def test_optimistic_lock_rejects_stale_commit_and_stale_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "vault.sqlite3")
            vault = HopperEpochVaultService(wal)
            vault.bootstrap_epoch_one("cfg-1", "v1", doc_count=4)
            e2 = vault.stage_epoch(1, "cfg-1", "v1", "d2", doc_count=4)
            e3 = vault.stage_epoch(1, "cfg-1", "v1", "d3", doc_count=4)

            vault.commit_epoch(e2.epoch_id, expected_version=1)
            with self.assertRaises(StaleEpochConflictError) as ctx:
                vault.commit_epoch(e3.epoch_id, expected_version=1)
            self.assertEqual(ctx.exception.expected_version, 1)
            self.assertEqual(ctx.exception.actual_version, 2)

            with self.assertRaises(StaleEpochConflictError):
                vault.rollback_epoch(expected_version=1, reason="stale_rollback")

    def test_config_hash_propagation_invalidates_three_downstream_modules(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "vault.sqlite3")
            pol_v1 = {"moisture_thresholds": {"dry_seal_max_pct": 0.35}, "rrf": {"k": 60}}
            pol_v2 = {"moisture_thresholds": {"dry_seal_max_pct": 0.28}, "rrf": {"k": 45}}
            h1 = compute_policy_config_hash(pol_v1)
            h2 = compute_policy_config_hash(pol_v2)
            self.assertNotEqual(h1, h2)

            m_idx = MoistureSlotIndexService(MoistureIndexPolicy.from_policy_dict(pol_v1, h1))
            m_idx.seed_hoppers(
                [
                    {
                        "hopper_id": "S01-H01",
                        "cement_grade": "PO42.5",
                        "moisture_pct": 0.31,
                        "dew_margin_c": 6.5,
                        "discharge_tph": 210.0,
                    }
                ],
                epoch_id=1,
            )
            searcher = SpoutBerthSearchService(RRFSearchConfig.from_policy_dict(pol_v1, h1))
            revoker = ClogAbortRevokerService()
            q = BerthSearchQuery("Q1", "PO42.5", "NORTH-1", 100.0, 0.6, 480, 540)
            searcher.search(q, m_idx.lookup_epoch(1), revoker)

            ledger = SiloIndexLedgerService(wal, active_config_hash=h1)
            ledger.record_voucher("EPOCH_PUBLISH", 1, 0, h1, 1, {"note": "v1"})

            vault = HopperEpochVaultService(wal, m_idx, searcher, ledger)
            vault.bootstrap_epoch_one(h1, "v1", doc_count=1)
            staged = vault.stage_epoch(1, h1, "v1", "d2", doc_count=1)
            ptr, prop = vault.commit_epoch(staged.epoch_id, expected_version=1, policy_dict=pol_v2)

            self.assertEqual(ptr.config_hash, h2)
            self.assertIsNotNone(prop)
            assert prop is not None
            self.assertEqual(prop.moisture_segments_invalidated, 1)
            self.assertEqual(prop.search_queries_evicted, 1)
            self.assertEqual(prop.ledger_vouchers_superseded, 1)
            self.assertEqual(
                set(prop.affected_modules),
                {"moisture_slot_idx", "spout_berth_search", "silo_index_ledger"},
            )
            self.assertEqual(m_idx.lookup_epoch(1).status, "STALE_CONFIG_HASH")

    def test_unknown_epoch_commit_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "vault.sqlite3")
            vault = HopperEpochVaultService(wal)
            vault.bootstrap_epoch_one("cfg-1", "v1", doc_count=2)
            with self.assertRaises(ValueError):
                vault.commit_epoch(999, expected_version=1)

    def test_rollback_without_healthy_prior_raises_runtime_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            wal = WalStorageEngine(Path(tmp) / "vault.sqlite3")
            vault = HopperEpochVaultService(wal)
            vault.bootstrap_epoch_one("cfg-1", "v1", doc_count=2)
            with self.assertRaises(RuntimeError):
                vault.rollback_epoch(expected_version=1)


if __name__ == "__main__":
    unittest.main()
