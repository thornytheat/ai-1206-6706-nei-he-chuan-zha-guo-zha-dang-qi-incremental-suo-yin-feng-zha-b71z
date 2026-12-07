"""Independent tests for draft_grid_seg quantization, half-open boundaries, and config caching."""

from __future__ import annotations

import unittest

from barge_lock_index.chamber_stream_in import NormalizedDeltaSlot
from barge_lock_index.core import ConfigCacheRegistry, parse_utc_half_open
from barge_lock_index.draft_grid_seg import DraftGridSegmentService, GridSegmentQuery
from barge_lock_index.lowwater_revoke import LowWaterRevokeService


def _make_slot(
    slot_id: str,
    canonical_id: str,
    start_iso: str,
    end_iso: str,
    water_level_m: float,
    max_draft_m: float,
) -> NormalizedDeltaSlot:
    s, e = parse_utc_half_open(start_iso, end_iso)
    return NormalizedDeltaSlot(
        canonical_id=canonical_id,
        raw_chamber_name=canonical_id,
        seq_no=1,
        slot_id=slot_id,
        start_epoch=s,
        end_epoch=e,
        water_level_m=water_level_m,
        max_draft_m=max_draft_m,
        queue_slack=0.75,
        exposure_pos=1,
        hydro_vector=(0.8,) * 8,
    )


class TestDraftGridSeg(unittest.TestCase):
    def test_half_open_utc_slot_boundaries(self) -> None:
        svc = DraftGridSegmentService()
        slots = [
            _make_slot("S-08", "LOCK-01-S", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 5.0, 4.0),
            _make_slot("S-09", "LOCK-01-S", "2026-12-06T09:00:00Z", "2026-12-06T10:00:00Z", 5.0, 4.0),
        ]
        svc.commit_epoch_segment("gen-1", slots, "cfg-1")
        q_start, q_end = parse_utc_half_open("2026-12-06T09:00:00Z", "2026-12-06T10:00:00Z")
        res = svc.query_grid(
            GridSegmentQuery(vessel_draft_m=3.5, water_level_m=5.0, start_epoch=q_start, end_epoch=q_end),
            gen_id="gen-1",
            config_hash="cfg-1",
        )
        hit_ids = [p.slot_id for p, _ in res.matched_postings]
        self.assertEqual(hit_ids, ["S-09"])

    def test_decimal_grid_bucket_quantization_no_float_drift(self) -> None:
        svc = DraftGridSegmentService(water_level_step_m="0.50", draft_step_m="0.25", min_water_level_m="1.50")
        slot = _make_slot("S-EXACT", "LOCK-03-N", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 4.5, 3.0)
        seg = svc.commit_epoch_segment("gen-1", [slot], "cfg-1")
        posting = seg.slots_by_id["S-EXACT"]
        self.assertEqual(posting.water_cell, 6)
        self.assertEqual(posting.draft_cell, 12)

    def test_immutable_epoch_segment_postings_tuple(self) -> None:
        svc = DraftGridSegmentService()
        slot = _make_slot("S-1", "LOCK-01-S", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 4.5, 3.5)
        seg = svc.commit_epoch_segment("gen-1", [slot], "cfg-1")
        for postings in seg.postings_by_bucket.values():
            self.assertIsInstance(postings, tuple)

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        registry = ConfigCacheRegistry(initial_config_hash="cfg-a", initial_gen_id="gen-1")
        svc = DraftGridSegmentService(cache_registry=registry)
        slot = _make_slot("S-1", "LOCK-01-S", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 5.0, 4.0)
        svc.commit_epoch_segment("gen-1", [slot], "cfg-a")
        s, e = parse_utc_half_open("2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")
        query = GridSegmentQuery(vessel_draft_m=3.0, water_level_m=5.0, start_epoch=s, end_epoch=e)

        first = svc.query_grid(query, gen_id="gen-1", config_hash="cfg-a")
        second = svc.query_grid(query, gen_id="gen-1", config_hash="cfg-a")
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        evicted = registry.propagate_generation_change("gen-1", "cfg-b")
        self.assertGreaterEqual(evicted["draft_grid_seg"], 1)
        third = svc.query_grid(query, gen_id="gen-1", config_hash="cfg-b")
        self.assertFalse(third.cache_hit)

    def test_draft_capacity_pruning_skips_shallow_chambers(self) -> None:
        svc = DraftGridSegmentService()
        slots = [
            _make_slot("S-SHALLOW", "LOCK-02-N", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 3.5, 2.5),
            _make_slot("S-DEEP", "LOCK-03-N", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 5.5, 4.5),
        ]
        svc.commit_epoch_segment("gen-1", slots, "cfg-1")
        s, e = parse_utc_half_open("2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")
        res = svc.query_grid(
            GridSegmentQuery(vessel_draft_m=3.8, water_level_m=5.0, start_epoch=s, end_epoch=e),
            gen_id="gen-1",
            config_hash="cfg-1",
        )
        self.assertEqual([p.slot_id for p, _ in res.matched_postings], ["S-DEEP"])

    def test_revoked_slots_dropped_on_segment_commit(self) -> None:
        revoke = LowWaterRevokeService()
        revoke.revoke_closure(
            {
                "tombstone_id": "REV-1",
                "chamber_name": "LOCK-01-S",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
            }
        )
        svc = DraftGridSegmentService(revoke_service=revoke)
        slots = [
            _make_slot("S-REV", "LOCK-01-S", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 5.0, 4.0),
            _make_slot("S-OK", "LOCK-03-N", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z", 5.0, 4.0),
        ]
        seg = svc.commit_epoch_segment("gen-1", slots, "cfg-1")
        self.assertEqual(seg.dropped_revoked_count, 1)
        self.assertNotIn("S-REV", seg.slots_by_id)
        self.assertIn("S-OK", seg.slots_by_id)

    def test_unknown_generation_returns_empty_result(self) -> None:
        svc = DraftGridSegmentService()
        s, e = parse_utc_half_open("2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")
        res = svc.query_grid(
            GridSegmentQuery(vessel_draft_m=2.0, water_level_m=4.0, start_epoch=s, end_epoch=e),
            gen_id="gen-missing",
        )
        self.assertEqual(res.matched_postings, [])


if __name__ == "__main__":
    unittest.main()
