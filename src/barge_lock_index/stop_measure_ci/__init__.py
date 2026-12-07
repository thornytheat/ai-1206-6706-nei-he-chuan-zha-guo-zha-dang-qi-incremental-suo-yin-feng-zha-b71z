"""Stopped-measurement chamber candidates with confidence intervals and borrow scope.

Public entry point: :class:`StopMeasureCiService`.

The subsystem implements the dispatch requirement that gate retrieval returns a
ranked list of measurement-stopped chambers with confidence intervals:

* all-zero stop-fill records are rejected as observations;
* the borrowable neighbour-observation range is decided from segment topology,
  distance radius, sill compatibility, and hydraulic similarity;
* borrowed evidence is affinity-weighted, variance-inflated, and shifted by a
  conservative offset so deeper neighbour readings cannot understate shallow risk;
* late supplements keyed by the same period revise the current state and every
  re-query recomputes ranking and CI together;
* observations covered by monotonic low-water tombstones are filtered at query
  time, so closure-voided observations never re-enter scoring after rollback.
"""

from .borrow_scope import (
    BorrowDonorDecision,
    BorrowScopeDecision,
    BorrowScopeResolver,
    BorrowTopology,
)
from .ci_estimator import (
    ConfidenceIntervalResult,
    ShallowRiskEstimate,
    WeightedSample,
    estimate_confidence_interval,
    estimate_shallow_risk,
    normal_cdf,
    z_score_for_level,
)
from .contracts import (
    BorrowPolicy,
    ChamberProfile,
    ObservationIngestReport,
    ObservationRecord,
    StopMeasureQuery,
    StopMeasureWindow,
)
from .observation_store import ObservationLedger, PeriodRevisionState
from .service import (
    StopMeasureCandidate,
    StopMeasureCandidateResponse,
    StopMeasureCiService,
)

# Descriptive aliases for callers / downstream test suites that name the
# capability after its two headline guarantees.
StopMeasureCandidateService = StopMeasureCiService
StopMeasureRankingService = StopMeasureCiService
ObservationBorrowService = StopMeasureCiService

__all__ = [
    "BorrowDonorDecision",
    "BorrowPolicy",
    "BorrowScopeDecision",
    "BorrowScopeResolver",
    "BorrowTopology",
    "ChamberProfile",
    "ConfidenceIntervalResult",
    "ObservationBorrowService",
    "ObservationIngestReport",
    "ObservationLedger",
    "ObservationRecord",
    "PeriodRevisionState",
    "ShallowRiskEstimate",
    "StopMeasureCandidate",
    "StopMeasureCandidateResponse",
    "StopMeasureCandidateService",
    "StopMeasureCiService",
    "StopMeasureRankingService",
    "StopMeasureQuery",
    "StopMeasureWindow",
    "WeightedSample",
    "estimate_confidence_interval",
    "estimate_shallow_risk",
    "normal_cdf",
    "z_score_for_level",
]
