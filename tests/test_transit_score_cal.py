"""Independent tests for transit_score_cal Welford stability, IPS debiasing, and batch invariance."""

from __future__ import annotations

import math
import unittest

from barge_lock_index.lock_berth_find import CandidateBerthHit
from barge_lock_index.transit_score_cal import TransitFeatureVector, TransitScoreCalService
from barge_lock_index.transit_score_cal.welford_scorer import (
    WelfordNormalizer,
    ips_clipped_weight,
)


class TestTransitScoreCal(unittest.TestCase):
    def test_welford_large_offset_no_catastrophic_cancellation(self) -> None:
        offset_rows = [
            [1_000_000.10, 1_000_000.20, 1_000_000.30, 1_000_000.40],
            [1_000_000.25, 1_000_000.35, 1_000_000.45, 1_000_000.55],
            [1_000_000.40, 1_000_000.50, 1_000_000.60, 1_000_000.70],
        ]
        centered_rows = [
            [0.10, 0.20, 0.30, 0.40],
            [0.25, 0.35, 0.45, 0.55],
            [0.40, 0.50, 0.60, 0.70],
        ]
        svc = TransitScoreCalService(welford_eps=1e-12)
        stats_offset = svc.fit_reference_stats(offset_rows)
        stats_centered = TransitScoreCalService(welford_eps=1e-12).fit_reference_stats(centered_rows)

        for v_off, v_ctr in zip(stats_offset.variances, stats_centered.variances):
            self.assertGreater(v_off, 0.0)
            self.assertFalse(math.isnan(v_off))
            self.assertAlmostEqual(v_off, v_ctr, places=9)

        transformed = svc.transform_features(offset_rows, stats_offset)
        for row in transformed:
            for val in row:
                self.assertTrue(math.isfinite(val))
                self.assertLess(abs(val), 2.0)

    def test_welford_zero_variance_constant_feature_safe(self) -> None:
        const_rows = [
            [42.0, 42.0, 42.0, 42.0],
            [42.0, 42.0, 42.0, 42.0],
            [42.0, 42.0, 42.0, 42.0],
        ]
        svc = TransitScoreCalService(welford_eps=1e-12)
        stats = svc.fit_reference_stats(const_rows)
        self.assertEqual(stats.variances, (0.0, 0.0, 0.0, 0.0))
        z_rows = svc.transform_features(const_rows, stats)
        for row in z_rows:
            self.assertEqual(row, (0.0, 0.0, 0.0, 0.0))

    def test_batch_invariance_single_vs_padded_batch(self) -> None:
        ref_rows = [
            [1.0, 0.8, 0.9, 0.03],
            [0.4, 0.5, 0.6, 0.02],
            [1.5, 0.9, 0.95, 0.05],
        ]
        svc = TransitScoreCalService()
        frozen_stats = svc.fit_reference_stats(ref_rows)

        target_vec = TransitFeatureVector(
            slot_id="SLOT-TARGET",
            canonical_id="LOCK-03-N",
            draft_margin_m=1.1,
            queue_slack=0.85,
            hydro_cosine=0.92,
            ips_uplift=0.04,
            exposure_pos=5,
            rrf_score=0.032,
            is_valid=True,
        )
        pad_vec = TransitFeatureVector(
            slot_id="PAD-SLOT",
            canonical_id="PAD",
            draft_margin_m=999.0,
            queue_slack=-999.0,
            hydro_cosine=-1.0,
            ips_uplift=500.0,
            exposure_pos=1,
            rrf_score=100.0,
            is_valid=False,
        )
        single_rep = svc.score_padded_vectors([target_vec], [True], frozen_stats)
        batch8_vectors = [target_vec] + [pad_vec] * 7
        batch8_mask = [True] + [False] * 7
        batch_rep = svc.score_padded_vectors(batch8_vectors, batch8_mask, frozen_stats)

        self.assertEqual(batch_rep.padded_ignored_count, 7)
        self.assertEqual(len(batch_rep.scored_candidates), 1)
        diff = abs(
            single_rep.scored_candidates[0].transit_priority_score
            - batch_rep.scored_candidates[0].transit_priority_score
        )
        self.assertLess(diff, 1e-9)
        self.assertLess(batch_rep.max_single_vs_batch_diff, 1e-9)

    def test_ips_clipped_debiasing_lifts_tail_berth(self) -> None:
        w_top = ips_clipped_weight(1, propensity_floor=0.15)
        w_tail = ips_clipped_weight(6, propensity_floor=0.15)
        w_extreme = ips_clipped_weight(50, propensity_floor=0.15)

        self.assertAlmostEqual(w_top, 1.0, places=9)
        self.assertGreater(w_tail, w_top)
        self.assertAlmostEqual(w_extreme, 1.0 / 0.15, places=9)

    def test_score_candidates_lifts_high_quality_tail_berth(self) -> None:
        svc = TransitScoreCalService()
        hits = [
            CandidateBerthHit(
                slot_id="SLOT-HEAD",
                canonical_id="LOCK-01-S",
                start_epoch=1000,
                end_epoch=4600,
                water_level_m=4.5,
                max_draft_m=3.6,
                queue_slack=0.50,
                exposure_pos=1,
                grid_raw_score=10.0,
                hydro_cosine=0.75,
                grid_rank=2,
                hydro_rank=2,
                rrf_score=0.032,
            ),
            CandidateBerthHit(
                slot_id="SLOT-TAIL-GEM",
                canonical_id="LOCK-03-N",
                start_epoch=1000,
                end_epoch=4600,
                water_level_m=5.2,
                max_draft_m=4.5,
                queue_slack=0.92,
                exposure_pos=6,
                grid_raw_score=15.0,
                hydro_cosine=0.95,
                grid_rank=1,
                hydro_rank=1,
                rrf_score=0.0328,
            ),
        ]
        report = svc.score_candidates(hits, vessel_draft_m=3.4)
        self.assertEqual(report.scored_candidates[0].slot_id, "SLOT-TAIL-GEM")
        self.assertGreater(report.scored_candidates[0].ips_weight, report.scored_candidates[1].ips_weight)

    def test_single_row_welford_fit_produces_finite_zero_var(self) -> None:
        norm = WelfordNormalizer(num_features=4, eps=1e-12)
        stats = norm.fit_stream([[2.0, 3.0, 4.0, 5.0]])
        self.assertEqual(stats.count, 1)
        self.assertEqual(stats.variances, (0.0, 0.0, 0.0, 0.0))
        z = WelfordNormalizer.transform_row([2.0, 3.0, 4.0, 5.0], stats)
        self.assertEqual(z, (0.0, 0.0, 0.0, 0.0))

    def test_empty_hits_returns_empty_report(self) -> None:
        svc = TransitScoreCalService()
        rep = svc.score_candidates([], vessel_draft_m=3.0)
        self.assertEqual(rep.scored_candidates, [])
        self.assertEqual(rep.max_single_vs_batch_diff, 0.0)


if __name__ == "__main__":
    unittest.main()
