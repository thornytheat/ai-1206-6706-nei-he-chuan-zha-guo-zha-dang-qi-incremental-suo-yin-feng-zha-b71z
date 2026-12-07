"""Compatibility facade for :mod:`barge_lock_index.stop_measure_ci`.

The canonical implementation lives in ``stop_measure_ci``; this package re-exports
the same public API (and aliases its submodules) so callers using the shorter
``stop_measure`` naming resolve to the identical implementation.
"""

from __future__ import annotations

import importlib
import sys

_CORE_PACKAGE = "barge_lock_index.stop_measure_ci"
for _submodule in ("contracts", "ci_estimator", "borrow_scope", "observation_store", "service"):
    sys.modules[f"{__name__}.{_submodule}"] = importlib.import_module(f"{_CORE_PACKAGE}.{_submodule}")

from barge_lock_index.stop_measure_ci import *  # noqa: E402,F401,F403
from barge_lock_index.stop_measure_ci import (  # noqa: E402
    StopMeasureCiService as StopMeasureService,
    StopMeasureCiService as StopMeasureCandidateService,
    StopMeasureCiService as StopMeasureRankingService,
)

__all__ = [
    "StopMeasureService",
    "StopMeasureCandidateService",
    "StopMeasureRankingService",
]
