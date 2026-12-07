"""Independent tests for lock_berth_find multi-path RRF retrieval and empty-pool safety."""

from __future__ import annotations

import unittest

from barge_lock_index.chamber_stream_in import NormalizedDeltaSlot
from barge_lock_index.core import ConfigCacheRegistry, parse_utc_half_open
from barge_lock_index.draft_grid_seg import DraftGridSegmentService
from barge_lock_index.lock_berth_find import LockBerthFindService
from barge_lock_index.lowwater_revoke import LowWaterRevokeService


def _slot(
    slot_id: str,
    canonical_id: str,
    water_level: float,
    max_draft: float,
    hydro_vec: tuple[float, ...],
    exposure_pos: int = 1,
) -> NormalizedDeltaSlot:
    s, e = parse_utc_half_open("2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")
    return NormalizedDeltaSlot(
        canonical_id=canonical_id,
        raw_chamber_name=canonical_id,
        seq_no=1,
        slot_id=slot_id,
        start_epoch=s,
        end_epoch=e,
        water_level_m=water_level,
        max_draft_m=max_draft,
        queue_slack=0.7,
        exposure_pos=exposure_pos,
        hydro_vector=hydro_vec,
    )


class TestLockBerthFind(unittest.TestCase):
    def test_rrf_invariant_to_raw_score_scaling(self) -> None:
        registry = ConfigCacheRegistry("cfg-1", "gen-1")
        grid = DraftGridSegmentService(cache_registry=registry)
        slots = [
            _slot("SLOT-A", "LOCK-01-S", 5.0, 4.6, (0.3, 0.3, 0.3, 0.3, 0.3, 0.3, 0.3, 0.3)),
            _slot("SLOT-B", "LOCK-03-N", 5.0, 4.0, (0.95, 0.95, 0.95, 0.95, 0.95, 0.95, 0.95, 0.95)),
            _slot("SLOT-C", "LOCK-02-N", 4.6, 3.8, (0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5, 0.5)),
        ]
        grid.commit_epoch_segment("gen-1", slots, "cfg-1")
        finder = LockBerthFindService(grid_service=grid, cache_registry=registry, rrf_k=60)

        base_q = {
            "vessel_draft_m": 3.5,
            "water_level_m": 5.0,
            "start_utc": "2026-12-06T08:00:00Z",
            "end_utc": "2026-12-06T09:00:00Z",
            "top_k": 3,
            "hydro_vector": [0.95] * 8,
            "grid_score_scale": 1.0,
        }
        scaled_q = dict(base_q)
        scaled_q["grid_score_scale"] = 1000.0

        r1 = finder.search(base_q, gen_id="gen-1", config_hash="cfg-1")
        r2 = finder.search(scaled_q, gen_id="gen-1", config_hash="cfg-1")
        self.assertEqual([h.slot_id for h in r1.hits], [h.slot_id for h in r2.hits])
        for h1, h2 in zip(r1.hits, r2.hits):
            self.assertAlmostEqual(h1.rrf_score, h2.rrf_score, places=12)

    def test_empty_pool_and_zero_positives_return_safe_status(self) -> None:
        registry = ConfigCacheRegistry("cfg-1", "gen-1")
        grid = DraftGridSegmentService(cache_registry=registry)
        grid.commit_epoch_segment(
            "gen-1",
            [_slot("SLOT-SHALLOW", "LOCK-02-N", 3.0, 2.2, (0.5,) * 8)],
            "cfg-1",
        )
        finder = LockBerthFindService(grid_service=grid, cache_registry=registry)
        resp = finder.search(
            {
                "vessel_draft_m": 5.0,
                "water_level_m": 3.0,
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "top_k": 5,
            },
            gen_id="gen-1",
            config_hash="cfg-1",
        )
        self.assertEqual(resp.status_code, "EMPTY_CANDIDATE_POOL")
        self.assertEqual(resp.hits, [])
        self.assertTrue(resp.zero_division_guarded)

        eval_empty = finder.evaluate_ranking(["SLOT-SHALLOW"], set(), k=5)
        self.assertEqual(eval_empty.status_code, "NO_RELEVANT_SLOTS")
        self.assertIsNone(eval_empty.precision_at_k)
        self.assertIsNone(eval_empty.ndcg_at_k)
        self.assertEqual(eval_empty.empty_positive_queries, 1)

    def test_all_candidates_revoked_returns_explicit_status(self) -> None:
        registry = ConfigCacheRegistry("cfg-1", "gen-1")
        revoke = LowWaterRevokeService()
        grid = DraftGridSegmentService(cache_registry=registry, revoke_service=revoke)
        grid.commit_epoch_segment(
            "gen-1",
            [_slot("SLOT-ONLY", "LOCK-03-N", 5.0, 4.0, (0.8,) * 8)],
            "cfg-1",
        )
        revoke.revoke_closure(
            {
                "tombstone_id": "REV-ALL",
                "chamber_name": "LOCK-03-N",
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
            }
        )
        finder = LockBerthFindService(grid_service=grid, revoke_service=revoke, cache_registry=registry)
        resp = finder.search(
            {
                "vessel_draft_m": 3.0,
                "water_level_m": 5.0,
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
            },
            gen_id="gen-1",
            config_hash="cfg-1",
        )
        self.assertEqual(resp.status_code, "ALL_CANDIDATES_REVOKED")
        self.assertEqual(resp.hits, [])

    def test_zero_norm_hydro_vector_safe_cosine(self) -> None:
        cos = LockBerthFindService.cosine_similarity([0.0] * 8, [0.8] * 8)
        self.assertEqual(cos, 0.0)

    def test_config_hash_propagation_invalidates_search_cache(self) -> None:
        registry = ConfigCacheRegistry("cfg-a", "gen-1")
        grid = DraftGridSegmentService(cache_registry=registry)
        grid.commit_epoch_segment(
            "gen-1",
            [_slot("SLOT-1", "LOCK-01-S", 5.0, 4.0, (0.8,) * 8)],
            "cfg-a",
        )
        finder = LockBerthFindService(grid_service=grid, cache_registry=registry)
        q = {
            "vessel_draft_m": 3.0,
            "water_level_m": 5.0,
            "start_utc": "2026-12-06T08:00:00Z",
            "end_utc": "2026-12-06T09:00:00Z",
        }
        r1 = finder.search(q, gen_id="gen-1", config_hash="cfg-a")
        r2 = finder.search(q, gen_id="gen-1", config_hash="cfg-a")
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)

        evicted = registry.propagate_generation_change("gen-1", "cfg-b")
        self.assertGreaterEqual(evicted["lock_berth_find"], 1)
        r3 = finder.search(q, gen_id="gen-1", config_hash="cfg-b")
        self.assertFalse(r3.cache_hit)

    def test_evaluate_ranking_computes_ndcg_and_precision(self) -> None:
        metrics = LockBerthFindService.evaluate_ranking(
            ["SLOT-1", "SLOT-2", "SLOT-3"], {"SLOT-1", "SLOT-3"}, k=3
        )
        self.assertEqual(metrics.status_code, "OK")
        self.assertAlmostEqual(metrics.precision_at_k or 0.0, 2.0 / 3.0, places=6)
        self.assertAlmostEqual(metrics.recall_at_k or 0.0, 1.0, places=6)
        self.assertGreater(metrics.ndcg_at_k or 0.0, 0.8)

    def test_rrf_combines_both_ranks_when_paths_disagree(self) -> None:
        registry = ConfigCacheRegistry("cfg-1", "gen-1")
        grid = DraftGridSegmentService(cache_registry=registry)
        slots = [
            _slot("SLOT-GRID-TOP", "LOCK-01-S", 5.0, 5.0, (0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)),
            _slot("SLOT-BALANCED", "LOCK-03-N", 5.0, 4.5, (0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9, 0.9)),
        ]
        grid.commit_epoch_segment("gen-1", slots, "cfg-1")
        finder = LockBerthFindService(grid_service=grid, cache_registry=registry, rrf_k=60)
        resp = finder.search(
            {
                "vessel_draft_m": 3.0,
                "water_level_m": 5.0,
                "start_utc": "2026-12-06T08:00:00Z",
                "end_utc": "2026-12-06T09:00:00Z",
                "hydro_vector": [0.9] * 8,
            },
            gen_id="gen-1",
            config_hash="cfg-1",
        )
        self.assertEqual(resp.status_code, "OK")
        self.assertEqual(len(resp.hits), 2)
        self.assertAlmostEqual(resp.hits[0].rrf_score, resp.hits[1].rrf_score, places=12)


if __name__ == "__main__":
    unittest.main()
