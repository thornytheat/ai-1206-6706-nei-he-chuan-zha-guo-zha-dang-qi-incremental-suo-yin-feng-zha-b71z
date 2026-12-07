"""Public service facade for Welford calibration and batch-invariant transit scoring."""

from __future__ import annotations

from typing import Sequence

from barge_lock_index.lock_berth_find.contracts import CandidateBerthHit

from .contracts import (
    BatchCalibrationReport,
    TransitFeatureVector,
    WelfordStats,
)
from .welford_scorer import (
    DEFAULT_PROPENSITIES,
    WelfordNormalizer,
    ips_clipped_weight,
    score_batch_with_mask,
)


class TransitScoreCalService:
    """Calibrates berth transit features with Welford stats and batch-invariant IPS scoring."""

    def __init__(
        self,
        welford_eps: float = 1e-12,
        ips_propensity_floor: float = 0.15,
        scoring_weights: tuple[float, float, float, float] = (0.42, 0.26, 0.20, 0.12),
        propensity_map: dict[int, float] | None = None,
    ) -> None:
        self._eps = float(welford_eps)
        self._ips_floor = float(ips_propensity_floor)
        self._weights = scoring_weights
        self._propensity_map = propensity_map or dict(DEFAULT_PROPENSITIES)
        self._reference_stats: WelfordStats | None = None

    def fit_reference_stats(self, feature_rows: Sequence[Sequence[float]]) -> WelfordStats:
        if not feature_rows:
            stats = WelfordStats(
                count=0,
                means=(0.0, 0.0, 0.0, 0.0),
                m2s=(0.0, 0.0, 0.0, 0.0),
                variances=(0.0, 0.0, 0.0, 0.0),
                eps=self._eps,
            )
            self._reference_stats = stats
            return stats
        dim = len(feature_rows[0])
        normalizer = WelfordNormalizer(num_features=dim, eps=self._eps)
        stats = normalizer.fit_stream(feature_rows)
        self._reference_stats = stats
        return stats

    def transform_features(
        self,
        feature_rows: Sequence[Sequence[float]],
        stats: WelfordStats | None = None,
    ) -> list[tuple[float, ...]]:
        target_stats = stats or self._reference_stats or self.fit_reference_stats(feature_rows)
        return [WelfordNormalizer.transform_row(row, target_stats) for row in feature_rows]

    def build_feature_vectors(
        self,
        hits: Sequence[CandidateBerthHit],
        vessel_draft_m: float,
    ) -> list[TransitFeatureVector]:
        vectors: list[TransitFeatureVector] = []
        for hit in hits:
            ips_w = ips_clipped_weight(
                hit.exposure_pos,
                propensity_map=self._propensity_map,
                propensity_floor=self._ips_floor,
            )
            vectors.append(
                TransitFeatureVector(
                    slot_id=hit.slot_id,
                    canonical_id=hit.canonical_id,
                    draft_margin_m=max(0.0, hit.max_draft_m - vessel_draft_m),
                    queue_slack=hit.queue_slack,
                    hydro_cosine=hit.hydro_cosine,
                    ips_uplift=hit.rrf_score * ips_w,
                    exposure_pos=hit.exposure_pos,
                    rrf_score=hit.rrf_score,
                    is_valid=True,
                )
            )
        return vectors

    def score_candidates(
        self,
        hits: Sequence[CandidateBerthHit],
        vessel_draft_m: float,
        frozen_stats: WelfordStats | None = None,
    ) -> BatchCalibrationReport:
        if not hits:
            return BatchCalibrationReport(
                scored_candidates=[],
                padded_ignored_count=0,
                max_single_vs_batch_diff=0.0,
                stats_snapshot=frozen_stats or self._reference_stats,
            )
        vectors = self.build_feature_vectors(hits, vessel_draft_m)
        stats = frozen_stats or self._reference_stats
        if stats is None:
            stats = self.fit_reference_stats([v.as_tuple() for v in vectors])
        return score_batch_with_mask(
            candidates=vectors,
            valid_mask=[True] * len(vectors),
            stats=stats,
            weights=self._weights,
            propensity_map=self._propensity_map,
            propensity_floor=self._ips_floor,
        )

    def score_padded_vectors(
        self,
        vectors: Sequence[TransitFeatureVector],
        valid_mask: Sequence[bool],
        frozen_stats: WelfordStats,
    ) -> BatchCalibrationReport:
        return score_batch_with_mask(
            candidates=vectors,
            valid_mask=valid_mask,
            stats=frozen_stats,
            weights=self._weights,
            propensity_map=self._propensity_map,
            propensity_floor=self._ips_floor,
        )
