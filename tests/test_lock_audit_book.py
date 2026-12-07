"""Independent tests for lock_audit_book quota conservation, vouchers, and atomic export."""

from __future__ import annotations

import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from barge_lock_index.core import ConfigCacheRegistry, LockWalStore, StoragePersistenceError
from barge_lock_index.lock_audit_book import LockAuditBookService


class TestLockAuditBook(unittest.TestCase):
    def test_decimal_largest_remainder_quota_conservation(self) -> None:
        quotas = LockAuditBookService.allocate_quotas(
            total_slots=10,
            chamber_weights={"LOCK-01-S": "1", "LOCK-02-N": "1", "LOCK-03-N": "1"},
            quantum="0.0001",
        )
        self.assertEqual(sum(q.allocated_slots for q in quotas), 10)
        self.assertEqual(sum(Decimal(q.exact_share) for q in quotas), Decimal("1.0000"))

    def test_quota_conservation_with_prime_slot_totals(self) -> None:
        quotas = LockAuditBookService.allocate_quotas(
            total_slots=97,
            chamber_weights={
                "LOCK-01-S": "0.17",
                "LOCK-02-N": "0.29",
                "LOCK-03-N": "0.31",
                "LOCK-04-E": "0.23",
            },
        )
        self.assertEqual(sum(q.allocated_slots for q in quotas), 97)
        self.assertEqual(sum(Decimal(q.exact_share) for q in quotas), Decimal("1.0000"))

    def test_record_voucher_persists_to_wal_store(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "audit.sqlite3"
            store = LockWalStore(db)
            svc = LockAuditBookService(store=store)
            v = svc.record_voucher(
                action="lowwater_rollback",
                from_gen_id="gen-2",
                to_gen_id="gen-1",
                gen_version=3,
                config_hash="hash-xyz",
                revoke_epoch=2,
                revoked_slot_ids=["SLOT-B", "SLOT-A"],
                chamber_slot_counts={"LOCK-01-S": 3, "LOCK-03-N": 4},
            )
            self.assertEqual(v.revoked_count, 2)
            self.assertEqual(v.revoked_slot_ids, ("SLOT-A", "SLOT-B"))
            reloaded = LockAuditBookService(store=LockWalStore(db))
            book = reloaded.get_book("gen-1", 3, "hash-xyz")
            self.assertEqual(len(book.vouchers), 1)
            self.assertEqual(book.vouchers[0]["voucher_id"], v.voucher_id)

    def test_config_hash_invalidates_audit_book_cache(self) -> None:
        registry = ConfigCacheRegistry("cfg-1", "gen-1")
        svc = LockAuditBookService(cache_registry=registry)
        b1 = svc.get_book("gen-1", 1, "cfg-1")
        b2 = svc.get_book("gen-1", 1, "cfg-1")
        self.assertFalse(b1.cache_hit)
        self.assertTrue(b2.cache_hit)

        evicted = registry.propagate_generation_change("gen-1", "cfg-2")
        self.assertGreaterEqual(evicted["lock_audit_book"], 1)
        b3 = svc.get_book("gen-1", 1, "cfg-2")
        self.assertFalse(b3.cache_hit)

    def test_atomic_json_export_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            svc = LockAuditBookService()
            svc.record_voucher(
                action="gen_switch",
                from_gen_id="gen-0",
                to_gen_id="gen-1",
                gen_version=2,
                config_hash="hash-1",
                revoke_epoch=0,
                revoked_slot_ids=[],
                chamber_slot_counts={"LOCK-01-S": 2},
            )
            export_file = Path(tmp) / "exports" / "book.json"
            report = svc.get_book("gen-1", 2, "hash-1", export_path=export_file)
            self.assertEqual(report.exported_path, str(export_file))
            loaded = json.loads(export_file.read_text(encoding="utf-8"))
            self.assertEqual(loaded["active_gen_id"], "gen-1")
            self.assertEqual(loaded["voucher_count"], 1)

    def test_atomic_export_blocker_file_raises_readonly_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "regular_file_blocker"
            blocker.write_text("occupied", encoding="utf-8")
            svc = LockAuditBookService()
            with self.assertRaises(StoragePersistenceError) as ctx:
                svc.get_book("gen-1", 1, "cfg-1", export_path=blocker / "book.json")
            self.assertEqual(ctx.exception.error_code, "ERR_STORAGE_READONLY")

    def test_zero_total_slots_quota_allocation(self) -> None:
        quotas = LockAuditBookService.allocate_quotas(
            total_slots=0,
            chamber_weights={"LOCK-01-S": "1", "LOCK-03-N": "1"},
        )
        self.assertEqual([q.allocated_slots for q in quotas], [0, 0])
        self.assertEqual(sum(Decimal(q.exact_share) for q in quotas), Decimal("1.0000"))


if __name__ == "__main__":
    unittest.main()
