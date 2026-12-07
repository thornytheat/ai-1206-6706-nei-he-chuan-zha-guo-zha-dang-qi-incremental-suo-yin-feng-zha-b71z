"""Independent tests for lowwater_revoke tombstones and non-resurrection guarantees."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from barge_lock_index.core import IntervalValidationError, LockWalStore, RevokedSlotError, parse_utc_half_open
from barge_lock_index.lowwater_revoke import LowWaterRevokeService


class TestLowWaterRevoke(unittest.TestCase):
    def test_half_open_closure_window_preserves_adjacent(self) -> None:
        svc = LowWaterRevokeService()
        svc.revoke_closure(
            {
                "tombstone_id": "REV-10-12",
                "chamber_name": "LOCK-03-N",
                "start_utc": "2026-12-06T10:00:00Z",
                "end_utc": "2026-12-06T12:00:00Z",
            }
        )
        s_before, e_before = parse_utc_half_open("2026-12-06T09:00:00Z", "2026-12-06T10:00:00Z")
        s_inside, e_inside = parse_utc_half_open("2026-12-06T11:00:00Z", "2026-12-06T12:00:00Z")
        s_after, e_after = parse_utc_half_open("2026-12-06T12:00:00Z", "2026-12-06T13:00:00Z")

        self.assertFalse(svc.check_slot("LOCK-03-N", s_before, e_before, "S-09").revoked)
        self.assertTrue(svc.check_slot("LOCK-03-N", s_inside, e_inside, "S-11").revoked)
        self.assertFalse(svc.check_slot("LOCK-03-N", s_after, e_after, "S-12").revoked)

    def test_monotonic_revoke_epoch_increments(self) -> None:
        svc = LowWaterRevokeService()
        t1 = svc.revoke_closure(
            {
                "tombstone_id": "REV-1",
                "chamber_name": "LOCK-01-S",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
            }
        )
        t2 = svc.revoke_closure(
            {
                "tombstone_id": "REV-2",
                "chamber_name": "LOCK-02-N",
                "start_utc": "2026-12-06T09:00:00Z",
                "end_utc": "2026-12-06T10:00:00Z",
            }
        )
        self.assertGreater(t2.revoke_epoch, t1.revoke_epoch)
        self.assertEqual(svc.latest_revoke_epoch, t2.revoke_epoch)

    def test_idempotent_tombstone_id_reuse(self) -> None:
        svc = LowWaterRevokeService()
        first = svc.revoke_closure(
            {
                "tombstone_id": "REV-SAME",
                "chamber_name": "LOCK-01-S",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
            }
        )
        second = svc.revoke_closure(
            {
                "tombstone_id": "REV-SAME",
                "chamber_name": "LOCK-01-S",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
            }
        )
        self.assertEqual(first.revoke_epoch, second.revoke_epoch)
        self.assertEqual(len(svc.snapshot().tombstones), 1)

    def test_assert_not_revoked_raises_structured_error(self) -> None:
        svc = LowWaterRevokeService()
        svc.revoke_closure(
            {
                "tombstone_id": "REV-SLOT",
                "chamber_name": "LOCK-03-N",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "slot_id": "SLOT-03N-0800",
            }
        )
        s, e = parse_utc_half_open("2026-12-06T15:00:00Z", "2026-12-06T16:00:00Z")
        with self.assertRaises(RevokedSlotError):
            svc.assert_not_revoked("LOCK-03-N", s, e, "SLOT-03N-0800")

    def test_filter_non_resurrecting_across_wal_reload(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = Path(tmp) / "revokes.sqlite3"
            store1 = LockWalStore(db)
            svc1 = LowWaterRevokeService(store=store1)
            svc1.revoke_closure(
                {
                    "tombstone_id": "REV-PERSIST",
                    "chamber_name": "LOCK-03-N",
                    "start_utc": "2026-12-06T10:00:00Z",
                    "end_utc": "2026-12-06T11:00:00Z",
                }
            )
            store2 = LockWalStore(db)
            svc2 = LowWaterRevokeService(store=store2)
            s_bad, e_bad = parse_utc_half_open("2026-12-06T10:00:00Z", "2026-12-06T11:00:00Z")
            s_good, e_good = parse_utc_half_open("2026-12-06T11:00:00Z", "2026-12-06T12:00:00Z")
            candidates = [
                ("LOCK-03-N", s_bad, e_bad, "SLOT-BAD"),
                ("LOCK-03-N", s_good, e_good, "SLOT-GOOD"),
            ]
            active, revoked = svc2.filter_non_resurrecting(candidates, lambda x: x)
            self.assertEqual([c[3] for c in active], ["SLOT-GOOD"])
            self.assertEqual(revoked, ["SLOT-BAD"])

    def test_other_chambers_unaffected_by_closure(self) -> None:
        svc = LowWaterRevokeService()
        svc.revoke_closure(
            {
                "tombstone_id": "REV-03N",
                "chamber_name": "LOCK-03-N",
                "start_utc": "2026-12-06T10:00:00Z",
                "end_utc": "2026-12-06T11:00:00Z",
            }
        )
        s, e = parse_utc_half_open("2026-12-06T10:00:00Z", "2026-12-06T11:00:00Z")
        self.assertFalse(svc.check_slot("LOCK-01-S", s, e, "SLOT-01S-1000").revoked)

    def test_invalid_closure_window_rejected(self) -> None:
        svc = LowWaterRevokeService()
        with self.assertRaises(IntervalValidationError):
            svc.revoke_closure(
                {
                    "tombstone_id": "REV-BAD",
                    "chamber_name": "LOCK-01-S",
                    "start_utc": "2026-12-06T11:00:00Z",
                    "end_utc": "2026-12-06T10:00:00Z",
                }
            )


if __name__ == "__main__":
    unittest.main()
