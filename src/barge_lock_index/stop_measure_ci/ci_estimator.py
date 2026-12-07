"""Weighted confidence intervals and conservative shallow-water risk estimation.

Borrowed neighbour observations are not treated as exchangeable with the target
chamber's own sensors. Their weights are scope-affinity discounted, their
dispersion is variance-inflated, cross-source heterogeneity widens the standard
error, and an asymmetric conservative offset shifts the planning bound downward.
The ranking therefore consumes the *lower* bound instead of a naive pooled mean,
so deep neighbour readings cannot quietly understate the target's shallow risk.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Sequence

from .contracts import DEFAULT_Z_VALUES


def z_score_for_level(confidence_level: float, z_values: dict[float, float] | None = None) -> float:
    """Return the two-sided normal z quantile for a confidence level (e.g. 0.95 -> 1.96)."""
    table = z_values or DEFAULT_Z_VALUES
    if confidence_level in table:
        return float(table[confidence_level])
    p = max(0.5, min(0.999999, float(confidence_level)))
    if p == 0.5:
        return 0.0
    # Acklam's rational approximation for the inverse normal CDF.
    a = (-3.969683028665376e1, 2.209460984245205e2, -2.759285104469687e2,
         1.383577518672690e2, -3.066479806614716e1, 2.506628277459239e0)
    b = (-5.447609879822406e1, 1.615858368580409e2, -1.556989798598866e2,
         6.680131188771972e1, -1.328068155288572e1)
    c = (-7.784894002430293e-3, -3.223964580411365e-1, -2.400758277161838e0,
         -2.549732539343734e0, 4.374664141464968e0, 2.938163982698783e0)
    d = (7.784695709041462e-3, 3.224671290700398e-1, 2.445134137142996e0,
         3.754408661907416e0)
    plow = 0.02425
    phigh = 1.0 - plow
    if p < plow:
        q = math.sqrt(-2.0 * math.log(p))
        numerator = (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
        denominator = (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
        return numerator / denominator
    if p <= phigh:
        q = p - 0.5
        r = q * q
        numerator = (((((a[0] * r + a[1]) * r + a[2]) * r + a[3]) * r + a[4]) * r + a[5]) * q
        denominator = (((((b[0] * r + b[1]) * r + b[2]) * r + b[3]) * r + b[4]) * r) + 1.0
        return numerator / denominator
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    numerator = (((((c[0] * q + c[1]) * q + c[2]) * q + c[3]) * q + c[4]) * q + c[5])
    denominator = (((d[0] * q + d[1]) * q + d[2]) * q + d[3]) * q + 1.0
    return -numerator / denominator


def normal_cdf(x: float) -> float:
    """Standard normal cumulative distribution function via erf."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


@dataclass(frozen=True)
class WeightedSample:
    """One evidence contribution with a fusion weight and source provenance."""

    value_m: float
    weight: float
    source_kind: str  # "direct" | "borrowed"
    source_id: str


@dataclass(frozen=True)
class ConfidenceIntervalResult:
    """CI plus the conservative planning bound used by the ranker."""

    available: bool
    confidence_level: float
    method: str
    estimate_m: float | None
    std_error_m: float | None
    margin_m: float | None
    low_m: float | None
    high_m: float | None
    conservative_bound_m: float | None
    predictive_sd_m: float | None
    n_observations: int
    n_effective: float
    borrow_share: float
    between_source_sd_m: float

    def to_dict(self) -> dict[str, object]:
        low = _round(self.low_m)
        high = _round(self.high_m)
        estimate = _round(self.estimate_m)
        return {
            "available": self.available,
            "metric": "water_level_m",
            "confidence_level": self.confidence_level,
            "confidence": self.confidence_level,
            "method": self.method,
            "estimate_m": estimate,
            "mean_m": estimate,
            "std_error_m": _round(self.std_error_m),
            "margin_m": _round(self.margin_m),
            "ci_low_m": low,
            "ci_high_m": high,
            "lower_m": low,
            "upper_m": high,
            "lower": low,
            "upper": high,
            "conservative_bound_m": _round(self.conservative_bound_m),
            "predictive_sd_m": _round(self.predictive_sd_m),
            "n_observations": self.n_observations,
            "n_effective": round(self.n_effective, 6),
            "borrow_share": round(self.borrow_share, 6),
            "between_source_sd_m": _round(self.between_source_sd_m),
        }


@dataclass(frozen=True)
class ShallowRiskEstimate:
    """Probability that the chamber stage falls below the drought warning line."""

    threshold_m: float
    probability: float | None
    ci_low_probability: float | None
    ci_high_probability: float | None
    band: str  # "LOW" | "MEDIUM" | "HIGH" | "UNAVAILABLE"

    def to_dict(self) -> dict[str, object]:
        return {
            "threshold_m": self.threshold_m,
            "shallow_risk_probability": _round(self.probability, 9),
            "risk_ci_low": _round(self.ci_low_probability, 9),
            "risk_ci_high": _round(self.ci_high_probability, 9),
            "risk_band": self.band,
        }


def _round(value: float | None, ndigits: int = 6) -> float | None:
    if value is None:
        return None
    return round(float(value), ndigits)


def empty_ci(confidence_level: float, method: str) -> ConfidenceIntervalResult:
    return ConfidenceIntervalResult(
        available=False,
        confidence_level=confidence_level,
        method=method,
        estimate_m=None,
        std_error_m=None,
        margin_m=None,
        low_m=None,
        high_m=None,
        conservative_bound_m=None,
        predictive_sd_m=None,
        n_observations=0,
        n_effective=0.0,
        borrow_share=0.0,
        between_source_sd_m=0.0,
    )


# Short alias used by callers that refer to the interval object as a "CI".
ConfidenceInterval = ConfidenceIntervalResult


def compute_confidence_interval(
    samples: Sequence[WeightedSample],
    confidence_level: float = 0.95,
    z_values: dict[float, float] | None = None,
    borrow_variance_inflation: float = 2.0,
    borrow_conservative_offset_m: float = 0.30,
) -> ConfidenceIntervalResult:
    """Alias for :func:`estimate_confidence_interval`."""
    return estimate_confidence_interval(
        samples,
        confidence_level=confidence_level,
        z_values=z_values,
        borrow_variance_inflation=borrow_variance_inflation,
        borrow_conservative_offset_m=borrow_conservative_offset_m,
    )


def estimate_confidence_interval(
    samples: Sequence[WeightedSample],
    confidence_level: float = 0.95,
    z_values: dict[float, float] | None = None,
    borrow_variance_inflation: float = 2.0,
    borrow_conservative_offset_m: float = 0.30,
    method: str = "weighted_normal_with_borrow_inflation",
) -> ConfidenceIntervalResult:
    """Compute weighted mean CI with borrowed-evidence inflation and conservative bound."""
    valid = [
        s for s in samples
        if s.weight > 0.0 and math.isfinite(s.value_m) and math.isfinite(s.weight)
    ]
    if not valid:
        return empty_ci(confidence_level, method)

    total_weight = sum(s.weight for s in valid)
    if total_weight <= 0.0:
        return empty_ci(confidence_level, method)

    mean = sum(s.weight * s.value_m for s in valid) / total_weight

    dispersion_num = 0.0
    for sample in valid:
        deviation_sq = (sample.value_m - mean) ** 2
        if sample.source_kind == "borrowed":
            deviation_sq *= max(1.0, float(borrow_variance_inflation))
        dispersion_num += sample.weight * deviation_sq
    weighted_variance = dispersion_num / total_weight
    predictive_sd = math.sqrt(max(0.0, weighted_variance))

    weight_sq_sum = sum(s.weight * s.weight for s in valid)
    n_effective = total_weight * total_weight / weight_sq_sum if weight_sq_sum > 0 else float(len(valid))

    source_weights: dict[str, float] = {}
    source_values: dict[str, list[float]] = {}
    for sample in valid:
        source_weights[sample.source_id] = source_weights.get(sample.source_id, 0.0) + sample.weight
        source_values.setdefault(sample.source_id, []).append(sample.value_m)
    source_means = {sid: sum(vals) / len(vals) for sid, vals in source_values.items()}
    between_variance = (
        sum(w * (source_means[sid] - mean) ** 2 for sid, w in source_weights.items()) / total_weight
    )
    between_sd = math.sqrt(max(0.0, between_variance))

    borrow_weight = sum(s.weight for s in valid if s.source_kind == "borrowed")
    borrow_share = borrow_weight / total_weight

    standard_error = math.sqrt(
        max(0.0, weighted_variance / max(n_effective, 1.0))
        + borrow_share * between_variance
    )
    z = z_score_for_level(confidence_level, z_values)
    margin = z * standard_error
    ci_low = mean - margin
    ci_high = mean + margin
    # Asymmetric conservatism: borrowed reliance shifts the scheduling bound down.
    conservative_bound = ci_low - float(borrow_conservative_offset_m) * borrow_share

    return ConfidenceIntervalResult(
        available=True,
        confidence_level=confidence_level,
        method=method,
        estimate_m=mean,
        std_error_m=standard_error,
        margin_m=margin,
        low_m=ci_low,
        high_m=ci_high,
        conservative_bound_m=conservative_bound,
        predictive_sd_m=predictive_sd,
        n_observations=len(valid),
        n_effective=n_effective,
        borrow_share=borrow_share,
        between_source_sd_m=between_sd,
    )


def estimate_shallow_risk(
    ci: ConfidenceIntervalResult,
    drought_threshold_m: float,
    risk_floor_sd_m: float = 1e-6,
) -> ShallowRiskEstimate:
    """Propagate the mean CI through the normal shallow-water threshold model."""
    if not ci.available or ci.estimate_m is None or ci.predictive_sd_m is None:
        return ShallowRiskEstimate(
            threshold_m=drought_threshold_m,
            probability=None,
            ci_low_probability=None,
            ci_high_probability=None,
            band="UNAVAILABLE",
        )
    sigma = max(risk_floor_sd_m, ci.predictive_sd_m)
    probability = normal_cdf((drought_threshold_m - ci.estimate_m) / sigma)
    risk_low = normal_cdf((drought_threshold_m - ci.high_m) / sigma)  # high mean -> low risk
    risk_high = normal_cdf((drought_threshold_m - ci.low_m) / sigma)  # low mean -> high risk
    probability = max(0.0, min(1.0, probability))
    risk_low = max(0.0, min(1.0, risk_low))
    risk_high = max(0.0, min(1.0, risk_high))
    if probability >= 0.50:
        band = "HIGH"
    elif probability >= 0.10:
        band = "MEDIUM"
    else:
        band = "LOW"
    return ShallowRiskEstimate(
        threshold_m=drought_threshold_m,
        probability=probability,
        ci_low_probability=risk_low,
        ci_high_probability=risk_high,
        band=band,
    )
