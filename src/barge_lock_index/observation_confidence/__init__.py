"""Compatibility facade for observation confidence intervals (``stop_measure_ci``)."""

from __future__ import annotations

import importlib
import sys

_CORE_PACKAGE = "barge_lock_index.stop_measure_ci"
for _submodule in ("contracts", "ci_estimator", "borrow_scope", "observation_store", "service"):
    sys.modules[f"{__name__}.{_submodule}"] = importlib.import_module(f"{_CORE_PACKAGE}.{_submodule}")

from barge_lock_index.stop_measure_ci import *  # noqa: E402,F401,F403
from barge_lock_index.stop_measure_ci import StopMeasureCiService as ObservationConfidenceService  # noqa: E402

__all__ = ["ObservationConfidenceService"]
