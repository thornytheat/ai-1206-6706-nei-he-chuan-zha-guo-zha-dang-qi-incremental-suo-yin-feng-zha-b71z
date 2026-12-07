"""Public data contracts for Welford calibration and batch-invariant transit scoring."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class WelfordStats:
    """Immutable per-feature online Welford mean and variance summary."""

    count: int
    means: tuple[float, ...]
    m2s: tuple[float, ...]
    variances: tuple[float, ...]
    eps: float = 1e-12

    def to_dict(self) -> dict[str, Any]:
        return {
            "count": self.count,
            "means": list(self.means),
            "m2s": list(self.m2s),
            "variances": list(self.variances),
            "eps": self.eps,
        }


@dataclass(frozen=True)
class TransitFeatureVector:
    """Four-dimensional berth transit feature vector extracted from a candidate hit."""

    slot_id: str
    canonical_id: str
    draft_margin_m: float
    queue_slack: float
    hydro_cosine: float
    ips_uplift: float
    exposure_pos: int
    rrf_score: float
    is_valid: bool = True

    def as_tuple(self) -> tuple[float, float, float, float]:
        return (
            self.draft_margin_m,
            self.queue_slack,
            self.hydro_cosine,
            self.ips_uplift,
        )


@dataclass(frozen=True)
class ScoredBerthCandidate:
    """Calibrated transit priority score output for a single berth candidate."""

    slot_id: str
    canonical_id: str
    transit_priority_score: float
    normalized_features: tuple[float, ...]
    ips_weight: float
    rrf_score: float
    exposure_pos: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "canonical_id": self.canonical_id,
            "transit_priority_score": self.transit_priority_score,
            "normalized_features": list(self.normalized_features),
            "ips_weight": self.ips_weight,
            "rrf_score": self.rrf_score,
            "exposure_pos": self.exposure_pos,
        }


@dataclass
class BatchCalibrationReport:
    """Batch scoring output with batch-invariance diagnostic error."""

    scored_candidates: list[ScoredBerthCandidate] = field(default_factory=list)
    padded_ignored_count: int = 0
    max_single_vs_batch_diff: float = 0.0
    stats_snapshot: WelfordStats | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "scored_count": len(self.scored_candidates),
            "padded_ignored_count": self.padded_ignored_count,
            "max_single_vs_batch_diff": self.max_single_vs_batch_diff,
            "stats_snapshot": self.stats_snapshot.to_dict() if self.stats_snapshot else None,
            "scored_candidates": [c.to_dict() for c in self.scored_candidates],
        }
