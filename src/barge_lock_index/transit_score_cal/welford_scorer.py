"""Welford single-pass normalizer, clipped IPS debiasing, and batch-invariant scorer."""

from __future__ import annotations

import math
from typing import Iterable, Sequence

from .contracts import (
    BatchCalibrationReport,
    ScoredBerthCandidate,
    TransitFeatureVector,
    WelfordStats,
)

DEFAULT_PROPENSITIES: dict[int, float] = {
    1: 1.0,
    2: 0.72,
    3: 0.54,
    4: 0.41,
    5: 0.31,
    6: 0.24,
    7: 0.19,
    8: 0.15,
}


def ips_clipped_weight(
    exposure_pos: int,
    propensity_map: dict[int, float] | None = None,
    propensity_floor: float = 0.15,
) -> float:
    """Compute clipped Inverse Propensity Score weight to counter top-slot exposure bias."""
    table = propensity_map or DEFAULT_PROPENSITIES
    pos = max(1, int(exposure_pos))
    raw_prop = table.get(pos)
    if raw_prop is None:
        raw_prop = 1.0 / (pos ** 0.75)
    clipped_prop = max(float(propensity_floor), min(1.0, float(raw_prop)))
    return 1.0 / clipped_prop


class WelfordNormalizer:
    """Numerically stable streaming Welford mean/variance normalizer."""

    def __init__(self, num_features: int = 4, eps: float = 1e-12) -> None:
        if num_features <= 0:
            raise ValueError("num_features must be positive")
        self.num_features = num_features
        self.eps = max(1e-18, float(eps))
        self._count = 0
        self._means = [0.0] * num_features
        self._m2s = [0.0] * num_features

    def update(self, row: Sequence[float]) -> None:
        if len(row) != self.num_features:
            raise ValueError(f"Expected {self.num_features} features, got {len(row)}")
        self._count += 1
        n = float(self._count)
        for i, val in enumerate(row):
            x = float(val)
            delta = x - self._means[i]
            self._means[i] += delta / n
            delta2 = x - self._means[i]
            self._m2s[i] += delta * delta2

    def fit_stream(self, rows: Iterable[Sequence[float]]) -> WelfordStats:
        for row in rows:
            self.update(row)
        return self.snapshot()

    def snapshot(self) -> WelfordStats:
        if self._count <= 1:
            variances = tuple(0.0 for _ in range(self.num_features))
        else:
            denom = float(self._count - 1)
            variances = tuple(max(0.0, m2 / denom) for m2 in self._m2s)
        return WelfordStats(
            count=self._count,
            means=tuple(self._means),
            m2s=tuple(self._m2s),
            variances=variances,
            eps=self.eps,
        )

    @staticmethod
    def transform_row(row: Sequence[float], stats: WelfordStats) -> tuple[float, ...]:
        """Normalize one feature row against frozen WelfordStats without div-by-zero."""
        if len(row) != len(stats.means):
            raise ValueError("Feature dimension mismatch during Welford transform")
        out: list[float] = []
        for x, mean, var in zip(row, stats.means, stats.variances):
            denom = math.sqrt(max(0.0, var) + stats.eps)
            out.append((float(x) - mean) / denom)
        return tuple(out)


def score_single_candidate(
    candidate: TransitFeatureVector,
    stats: WelfordStats,
    weights: tuple[float, float, float, float],
    propensity_map: dict[int, float] | None = None,
    propensity_floor: float = 0.15,
) -> ScoredBerthCandidate:
    """Pure per-candidate scoring using frozen WelfordStats so batch=1 matches padded batch."""
    z_feats = WelfordNormalizer.transform_row(candidate.as_tuple(), stats)
    linear = sum(w * z for w, z in zip(weights, z_feats))
    ips_w = ips_clipped_weight(
        candidate.exposure_pos,
        propensity_map=propensity_map,
        propensity_floor=propensity_floor,
    )
    # Bounded smooth priority score combining calibrated z-score, RRF base, and IPS uplift
    clamped_linear = max(-30.0, min(30.0, linear))
    prob_component = 1.0 / (1.0 + math.exp(-clamped_linear))
    priority = 0.65 * prob_component + 0.35 * min(1.0, candidate.rrf_score * 30.0 * math.sqrt(ips_w))
    return ScoredBerthCandidate(
        slot_id=candidate.slot_id,
        canonical_id=candidate.canonical_id,
        transit_priority_score=priority,
        normalized_features=z_feats,
        ips_weight=ips_w,
        rrf_score=candidate.rrf_score,
        exposure_pos=candidate.exposure_pos,
    )


def score_batch_with_mask(
    candidates: Sequence[TransitFeatureVector],
    valid_mask: Sequence[bool],
    stats: WelfordStats,
    weights: tuple[float, float, float, float] = (0.42, 0.26, 0.20, 0.12),
    propensity_map: dict[int, float] | None = None,
    propensity_floor: float = 0.15,
) -> BatchCalibrationReport:
    """Score a padded batch while strictly ignoring masked slots to guarantee batch invariance."""
    if len(candidates) != len(valid_mask):
        raise ValueError("candidates and valid_mask lengths must match")
    scored: list[ScoredBerthCandidate] = []
    padded_count = 0
    for cand, is_valid in zip(candidates, valid_mask):
        if not is_valid or not cand.is_valid:
            padded_count += 1
            continue
        scored.append(
            score_single_candidate(
                candidate=cand,
                stats=stats,
                weights=weights,
                propensity_map=propensity_map,
                propensity_floor=propensity_floor,
            )
        )

    max_diff = 0.0
    for item, cand in zip(scored, [c for c, m in zip(candidates, valid_mask) if m and c.is_valid]):
        single_ref = score_single_candidate(
            candidate=cand,
            stats=stats,
            weights=weights,
            propensity_map=propensity_map,
            propensity_floor=propensity_floor,
        )
        diff = abs(item.transit_priority_score - single_ref.transit_priority_score)
        if diff > max_diff:
            max_diff = diff

    scored.sort(key=lambda s: (-s.transit_priority_score, s.slot_id))
    return BatchCalibrationReport(
        scored_candidates=scored,
        padded_ignored_count=padded_count,
        max_single_vs_batch_diff=max_diff,
        stats_snapshot=stats,
    )
