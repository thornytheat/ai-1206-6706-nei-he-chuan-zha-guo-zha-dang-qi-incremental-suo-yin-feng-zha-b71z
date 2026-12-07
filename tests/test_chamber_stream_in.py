"""Independent tests for chamber_stream_in Union-Find canonicalization and deduplication."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from barge_lock_index.chamber_stream_in import (
    AliasPair,
    ChamberDeltaEvent,
    ChamberStreamService,
)
from barge_lock_index.core import BadPayloadError, IntervalValidationError, LockWalStore


class TestChamberStreamIn(unittest.TestCase):
    def test_alias_union_find_order_invariance(self) -> None:
        pairs_forward = [
            ["3#N", "三闸北"],
            ["三闸北", "三号闸北室"],
            ["三号闸北室", "LOCK-03-N"],
        ]
        pairs_reversed = list(reversed(pairs_forward))
        svc_a = ChamberStreamService(seed_aliases=pairs_forward)
        svc_b = ChamberStreamService(seed_aliases=pairs_reversed)
        for label in ("3#N", "三闸北", "三号闸北室", "LOCK-03-N"):
            self.assertEqual(svc_a.resolve_canonical_chamber(label), "LOCK-03-N")
            self.assertEqual(svc_b.resolve_canonical_chamber(label), "LOCK-03-N")

    def test_nonstandard_aliases_pick_deterministic_lex_min(self) -> None:
        svc1 = ChamberStreamService(seed_aliases=[["EAST-B", "EAST-A"], ["EAST-C", "EAST-B"]])
        svc2 = ChamberStreamService(seed_aliases=[["EAST-C", "EAST-B"], ["EAST-A", "EAST-B"]])
        self.assertEqual(svc1.resolve_canonical_chamber("EAST-C"), "EAST-A")
        self.assertEqual(svc2.resolve_canonical_chamber("EAST-C"), "EAST-A")

    def test_deduplication_across_aliases_by_canonical_seq(self) -> None:
        svc = ChamberStreamService(seed_aliases=[["三号闸北室", "LOCK-03-N"], ["3#N", "LOCK-03-N"]])
        deltas = [
            {
                "chamber_name": "3#N",
                "seq_no": 501,
                "slot_id": "S-1",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "water_level_m": 4.2,
                "max_draft_m": 3.4,
            },
            {
                "chamber_name": "三号闸北室",
                "seq_no": 501,
                "slot_id": "S-1-DUP",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "water_level_m": 4.2,
                "max_draft_m": 3.4,
            },
        ]
        report = svc.ingest_batch(deltas)
        self.assertEqual(len(report.accepted_slots), 1)
        self.assertEqual(report.accepted_slots[0].canonical_id, "LOCK-03-N")
        self.assertEqual(report.dedup_dropped_count, 1)
        self.assertEqual(report.conflict_seq_keys, [])

    def test_conflicting_duplicate_seq_flagged(self) -> None:
        svc = ChamberStreamService(seed_aliases=[["3#N", "LOCK-03-N"]])
        deltas = [
            {
                "chamber_name": "3#N",
                "seq_no": 10,
                "slot_id": "S-A",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "water_level_m": 4.2,
                "max_draft_m": 3.4,
            },
            {
                "chamber_name": "LOCK-03-N",
                "seq_no": 10,
                "slot_id": "S-B",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "water_level_m": 3.1,
                "max_draft_m": 2.5,
            },
        ]
        report = svc.ingest_batch(deltas)
        self.assertEqual(report.dedup_dropped_count, 1)
        self.assertEqual(report.conflict_seq_keys, ["LOCK-03-N:10"])

    def test_mixed_timezone_offsets_normalized_to_utc(self) -> None:
        svc = ChamberStreamService()
        deltas = [
            {
                "chamber_name": "LOCK-01-S",
                "seq_no": 1,
                "slot_id": "S-Z",
                "start_utc": "2026-12-06T10:00:00Z",
                "end_utc": "2026-12-06T11:00:00Z",
                "water_level_m": 5.0,
                "max_draft_m": 4.0,
            },
            {
                "chamber_name": "LOCK-02-N",
                "seq_no": 2,
                "slot_id": "S-8",
                "start_utc": "2026-12-06T18:00:00+08:00",
                "end_utc": "2026-12-06T19:00:00+08:00",
                "water_level_m": 5.0,
                "max_draft_m": 4.0,
            },
        ]
        report = svc.ingest_batch(deltas)
        self.assertEqual(
            report.accepted_slots[0].start_epoch,
            report.accepted_slots[1].start_epoch,
        )
        self.assertEqual(
            report.accepted_slots[0].end_epoch,
            report.accepted_slots[1].end_epoch,
        )

    def test_invalid_interval_and_bad_vector_rejected(self) -> None:
        with self.assertRaises(IntervalValidationError):
            ChamberDeltaEvent.from_dict(
                {
                    "chamber_name": "LOCK-01-S",
                    "seq_no": 1,
                    "slot_id": "BAD-INT",
                    "start_utc": "2026-12-06T10:00:00Z",
                    "end_utc": "2026-12-06T10:00:00Z",
                    "water_level_m": 4.5,
                    "max_draft_m": 3.5,
                }
            )
        with self.assertRaises(BadPayloadError):
            AliasPair.from_raw(["ONLY_ONE"])

    def test_wal_store_persistence_of_aliases_and_deltas(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = LockWalStore(Path(tmp) / "stream.sqlite3")
            svc = ChamberStreamService(store=store, seed_aliases=[["三号闸北室", "LOCK-03-N"]])
            report = svc.ingest_batch(
                [
                    {
                        "chamber_name": "三号闸北室",
                        "seq_no": 99,
                        "slot_id": "SLOT-99",
                        "start_utc": "2026-12-06T08:00:00Z",
                        "end_utc": "2026-12-06T09:00:00Z",
                        "water_level_m": 4.8,
                        "max_draft_m": 3.9,
                    }
                ]
            )
            self.assertEqual(report.accepted_slots[0].canonical_id, "LOCK-03-N")


if __name__ == "__main__":
    unittest.main()
