"""Public contracts for stopped-measurement chamber candidates with confidence intervals.

The subsystem answers one dispatch question: during a planning window, which
measurement-stopped lock chambers can still be scheduled, how trustworthy is the
water-level evidence (own observations vs. scoped neighbour borrowing), and what
confidence interval / shallow-water risk bounds should the dispatcher see?

Key invariants encoded here:
- all-zero stop-fill records are messages, not valid observations;
- a revision key is ``(canonical_id, period_start, period_end)``: a late
  supplement replaces the current revision of the SAME period;
- confidence intervals are always derived from the current ledger state, so a
  re-query after a revision recomputes ranking and CI together.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError, parse_utc_half_open

DEFAULT_Z_VALUES: dict[float, float] = {
    0.90: 1.6448536269514722,
    0.95: 1.959963984540054,
    0.99: 2.5758293035489004,
}

ZERO_FORCED_STATUSES = frozenset({"stopped_zero_fill", "zero_fill", "stop_measurement"})


@dataclass(frozen=True)
class ObservationRecord:
    """One water-level / draft observation for a chamber period.

    The period interval is half-open ``[period_start_epoch, period_end_epoch)``.
    Records carrying only zero measurement values (the gateway's stop-measurement
    fill) are accepted for audit but flagged invalid and never enter statistics.
    """

    chamber_name: str
    canonical_id: str
    period_start_utc: str
    period_end_utc: str
    start_epoch: int
    end_epoch: int
    water_level_m: float
    record_id: str = ""
    seq_no: int = 0
    revision_no: int = 1
    arrived_at_utc: str | None = None
    source: str = "sensor"
    measurement_status: str = "normal"
    measured_depth_m: float | None = None
    max_draft_m: float | None = None
    hydro_vector: tuple[float, ...] | None = None
    slot_id: str = ""
    note: str = ""

    @property
    def period_key(self) -> str:
        return f"{self.canonical_id}|{self.start_epoch}|{self.end_epoch}"

    def all_zero_fill(self, zero_fields: tuple[str, ...] | list[str] = (
        "water_level_m",
        "measured_depth_m",
        "max_draft_m",
    )) -> bool:
        """Return True when every configured measurement field is absent-or-zero."""
        values: list[float] = []
        for name in zero_fields:
            value = getattr(self, name, None)
            if value is None:
                continue
            values.append(float(value))
        if not values:
            return True
        return all(abs(v) <= 1e-12 for v in values)

    def is_valid_observation(
        self,
        zero_fields: tuple[str, ...] | list[str] = ("water_level_m", "measured_depth_m", "max_draft_m"),
        forced_invalid_statuses: frozenset[str] | set[str] = ZERO_FORCED_STATUSES,
    ) -> bool:
        """A valid observation needs a positive stage and must not be a zero stop-fill."""
        if str(self.measurement_status).strip().lower() in forced_invalid_statuses:
            return False
        if self.water_level_m <= 0.0:
            return False
        return not self.all_zero_fill(zero_fields)

    @classmethod
    def from_dict(cls, raw: dict[str, Any], canonical_id: str | None = None) -> "ObservationRecord":
        if not isinstance(raw, dict):
            raise BadPayloadError("Observation record must be a JSON object")
        chamber_name = str(raw.get("chamber_name", raw.get("canonical_id", ""))).strip()
        resolved_canonical = str(canonical_id or raw.get("canonical_id", chamber_name)).strip()
        if not chamber_name and not resolved_canonical:
            raise BadPayloadError("Observation record requires chamber_name or canonical_id")
        start_iso = str(raw.get("period_start_utc", raw.get("start_utc", "")))
        end_iso = str(raw.get("period_end_utc", raw.get("end_utc", "")))
        start_epoch, end_epoch = parse_utc_half_open(start_iso, end_iso)

        water_level = float(raw.get("water_level_m", 0.0))
        measured_depth = raw.get("measured_depth_m")
        max_draft = raw.get("max_draft_m")
        vec_raw = raw.get("hydro_vector")
        hydro_vector: tuple[float, ...] | None = None
        if vec_raw is not None:
            if not isinstance(vec_raw, (list, tuple)) or len(vec_raw) != 8:
                raise BadPayloadError("Observation hydro_vector must contain 8 numeric dimensions when provided")
            hydro_vector = tuple(float(v) for v in vec_raw)

        revision_no = int(raw.get("revision_no", 1))
        if revision_no < 1:
            raise BadPayloadError(f"revision_no must be >= 1, got {revision_no}")
        seq_no = int(raw.get("seq_no", 0))
        if seq_no < 0:
            raise BadPayloadError(f"seq_no must be non-negative, got {seq_no}")

        return cls(
            chamber_name=chamber_name or resolved_canonical,
            canonical_id=resolved_canonical,
            period_start_utc=start_iso,
            period_end_utc=end_iso,
            start_epoch=start_epoch,
            end_epoch=end_epoch,
            water_level_m=water_level,
            record_id=str(raw.get("record_id", raw.get("observation_id", ""))).strip(),
            seq_no=seq_no,
            revision_no=revision_no,
            arrived_at_utc=raw.get("arrived_at_utc") or raw.get("received_at_utc"),
            source=str(raw.get("source", "sensor")),
            measurement_status=str(raw.get("measurement_status", "normal")),
            measured_depth_m=None if measured_depth is None else float(measured_depth),
            max_draft_m=None if max_draft is None else float(max_draft),
            hydro_vector=hydro_vector,
            slot_id=str(raw.get("slot_id", "")).strip(),
            note=str(raw.get("note", "")),
        )

    def to_payload(self) -> dict[str, Any]:
        """Serializable payload persisted in WAL and used to rebuild ledger state."""
        return {
            "record_id": self.record_id,
            "chamber_name": self.chamber_name,
            "canonical_id": self.canonical_id,
            "seq_no": self.seq_no,
            "revision_no": self.revision_no,
            "arrived_at_utc": self.arrived_at_utc,
            "source": self.source,
            "measurement_status": self.measurement_status,
            "period_start_utc": self.period_start_utc,
            "period_end_utc": self.period_end_utc,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "water_level_m": self.water_level_m,
            "measured_depth_m": self.measured_depth_m,
            "max_draft_m": self.max_draft_m,
            "hydro_vector": list(self.hydro_vector) if self.hydro_vector is not None else None,
            "slot_id": self.slot_id,
            "note": self.note,
        }

    def to_dict(self) -> dict[str, Any]:
        return self.to_payload()


@dataclass(frozen=True)
class StopMeasureWindow:
    """Explicit measurement-suspension window for a chamber."""

    window_id: str
    canonical_id: str
    start_epoch: int
    end_epoch: int
    start_utc: str
    end_utc: str
    reason: str = "stop_measurement"

    @classmethod
    def from_dict(cls, raw: dict[str, Any], canonical_id: str | None = None) -> "StopMeasureWindow":
        if not isinstance(raw, dict):
            raise BadPayloadError("Stop-measure window must be a JSON object")
        chamber = str(raw.get("chamber_name", raw.get("canonical_id", ""))).strip()
        resolved = str(canonical_id or raw.get("canonical_id", chamber)).strip()
        if not chamber and not resolved:
            raise BadPayloadError("Stop-measure window requires chamber_name or canonical_id")
        start_iso = str(raw.get("start_utc", raw.get("period_start_utc", "")))
        end_iso = str(raw.get("end_utc", raw.get("period_end_utc", "")))
        start_epoch, end_epoch = parse_utc_half_open(start_iso, end_iso)
        window_id = str(raw.get("window_id", raw.get("id", ""))).strip()
        if not window_id:
            window_id = f"STOP-{resolved}-{start_epoch}-{end_epoch}"
        return cls(
            window_id=window_id,
            canonical_id=resolved,
            start_epoch=start_epoch,
            end_epoch=end_epoch,
            start_utc=start_iso,
            end_utc=end_iso,
            reason=str(raw.get("reason", "stop_measurement")),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "canonical_id": self.canonical_id,
            "start_utc": self.start_utc,
            "end_utc": self.end_utc,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class ChamberProfile:
    """Static waterway / hydraulic profile used to judge neighbour borrow compatibility."""

    canonical_id: str
    name: str = ""
    sill_elevation_m: float = 0.0
    design_width_m: float = 0.0
    hydro_profile: tuple[float, ...] = ()

    @classmethod
    def from_dict(cls, canonical_id: str, raw: dict[str, Any]) -> "ChamberProfile":
        vec = raw.get("hydro_profile", raw.get("hydro_vector", ()))
        if not isinstance(vec, (list, tuple)):
            raise BadPayloadError(f"hydro_profile for {canonical_id} must be a list")
        return cls(
            canonical_id=canonical_id,
            name=str(raw.get("name", "")),
            sill_elevation_m=float(raw.get("sill_elevation_m", 0.0)),
            design_width_m=float(raw.get("design_width_m", 0.0)),
            hydro_profile=tuple(float(v) for v in vec),
        )


@dataclass(frozen=True)
class BorrowPolicy:
    """Tunable scope and conservatism parameters for neighbour observation borrowing."""

    confidence_level: float = 0.95
    z_values: dict[float, float] = field(default_factory=lambda: dict(DEFAULT_Z_VALUES))
    drought_threshold_m: float = 2.80
    threshold_guard_m: float = 0.20
    zero_fields: tuple[str, ...] = ("water_level_m", "measured_depth_m", "max_draft_m")
    forced_invalid_statuses: frozenset[str] = ZERO_FORCED_STATUSES
    borrow_enabled: bool = True
    max_radius_km: float = 12.0
    same_segment_only: bool = True
    max_sill_diff_m: float = 0.60
    min_hydro_cosine: float = 0.55
    min_affinity: float = 0.25
    base_weight: float = 0.60
    distance_decay_km: float = 6.0
    variance_inflation: float = 2.0
    conservative_offset_m: float = 0.30
    max_donors: int = 3
    max_borrowed_observations: int = 12
    w_distance: float = 0.50
    w_sill: float = 0.20
    w_hydro: float = 0.30
    ranking_mode: str = "support_tier_then_conservative_bound"
    tier_bonus: dict[str, float] = field(
        default_factory=lambda: {"direct": 100.0, "borrowed": 50.0, "none": 0.0}
    )
    safety_scale: float = 10.0
    risk_penalty_scale: float = 20.0

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "BorrowPolicy":
        raw = raw or {}
        borrow = raw.get("borrow", {}) or {}
        zero = raw.get("zero_fill", {}) or {}
        ranking = raw.get("ranking", {}) or {}
        z_raw = raw.get("z_values", {}) or {}
        z_values = dict(DEFAULT_Z_VALUES)
        for key, value in z_raw.items():
            try:
                z_values[float(key)] = float(value)
            except (TypeError, ValueError):
                continue
        weights = borrow.get("affinity_weights", {}) or {}
        tier_bonus = dict(ranking.get("tier_bonus", {}) or {})
        confidence = float(raw.get("confidence_level", 0.95))
        if not 0.5 < confidence < 0.9999:
            raise BadPayloadError("confidence_level must lie within (0.5, 0.9999)")
        return cls(
            confidence_level=confidence,
            z_values=z_values,
            drought_threshold_m=float(raw.get("drought_threshold_m", 2.80)),
            threshold_guard_m=float(raw.get("threshold_guard_m", 0.20)),
            zero_fields=tuple(zero.get("zero_value_fields", ("water_level_m", "measured_depth_m", "max_draft_m"))),
            forced_invalid_statuses=frozenset(
                s.lower() for s in zero.get("forced_invalid_statuses", tuple(ZERO_FORCED_STATUSES))
            ),
            borrow_enabled=bool(borrow.get("enabled", True)),
            max_radius_km=float(borrow.get("max_radius_km", 12.0)),
            same_segment_only=bool(borrow.get("same_segment_only", True)),
            max_sill_diff_m=float(borrow.get("max_sill_elevation_diff_m", "0.60")),
            min_hydro_cosine=float(borrow.get("min_hydro_cosine", 0.55)),
            min_affinity=float(borrow.get("min_scope_affinity", 0.25)),
            base_weight=float(borrow.get("base_weight", 0.60)),
            distance_decay_km=float(borrow.get("distance_decay_km", 6.0)),
            variance_inflation=float(borrow.get("variance_inflation", 2.0)),
            conservative_offset_m=float(borrow.get("conservative_offset_m", "0.30")),
            max_donors=int(borrow.get("max_donors", 3)),
            max_borrowed_observations=int(borrow.get("max_borrowed_observations", 12)),
            w_distance=float(weights.get("distance", 0.50)),
            w_sill=float(weights.get("sill", 0.20)),
            w_hydro=float(weights.get("hydro", 0.30)),
            ranking_mode=str(ranking.get("mode", "support_tier_then_conservative_bound")),
            tier_bonus={
                "direct": float(tier_bonus.get("direct", 100.0)),
                "borrowed": float(tier_bonus.get("borrowed", 50.0)),
                "none": float(tier_bonus.get("none", 0.0)),
            },
            safety_scale=float(ranking.get("safety_scale", 10.0)),
            risk_penalty_scale=float(ranking.get("risk_penalty_scale", 20.0)),
        )


@dataclass(frozen=True)
class StopMeasureQuery:
    """Candidate retrieval request for stopped-measurement chambers."""

    start_utc: str
    end_utc: str
    start_epoch: int
    end_epoch: int
    vessel_draft_m: float = 0.0
    water_level_m: float | None = None
    confidence_level: float | None = None
    top_k: int = 10
    chamber_names: tuple[str, ...] = ()
    candidate_scope: str = "stopped"  # "stopped" | "all"
    include_all_chambers: bool = False

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "StopMeasureQuery":
        if not isinstance(raw, dict):
            raise BadPayloadError("Stop-measure query must be a JSON object")
        start_iso = str(raw.get("start_utc", raw.get("period_start_utc", "")))
        end_iso = str(raw.get("end_utc", raw.get("period_end_utc", "")))
        start_epoch, end_epoch = parse_utc_half_open(start_iso, end_iso)
        vessel_draft = float(raw.get("vessel_draft_m", 0.0) or 0.0)
        if vessel_draft < 0.0:
            raise BadPayloadError("vessel_draft_m must be >= 0")
        water_level = raw.get("water_level_m")
        top_k = int(raw.get("top_k", 10))
        if top_k <= 0:
            raise BadPayloadError("top_k must be positive")
        names_raw = raw.get("chamber_names", raw.get("chamber_ids", raw.get("chambers", [])))
        if names_raw is None:
            names_raw = []
        if not isinstance(names_raw, (list, tuple)):
            raise BadPayloadError("chamber_names must be a list of chamber labels")
        scope = str(raw.get("candidate_scope", "stopped")).strip().lower()
        if scope not in ("stopped", "all"):
            raise BadPayloadError("candidate_scope must be 'stopped' or 'all'")
        level = raw.get("confidence_level")
        confidence = None if level is None else float(level)
        if confidence is not None and not 0.5 < confidence < 0.9999:
            raise BadPayloadError("confidence_level must lie within (0.5, 0.9999)")
        return cls(
            start_utc=start_iso,
            end_utc=end_iso,
            start_epoch=start_epoch,
            end_epoch=end_epoch,
            vessel_draft_m=vessel_draft,
            water_level_m=None if water_level is None else float(water_level),
            confidence_level=confidence,
            top_k=top_k,
            chamber_names=tuple(str(n) for n in names_raw if str(n).strip()),
            candidate_scope=scope,
            include_all_chambers=bool(raw.get("include_all_chambers", False)),
        )

    def fingerprint(self) -> str:
        return (
            f"s={self.start_epoch}|e={self.end_epoch}|draft={self.vessel_draft_m:.4f}|"
            f"k={self.top_k}|level={self.confidence_level}|scope={self.candidate_scope}|"
            f"chambers={','.join(self.chamber_names)}"
        )


@dataclass
class ObservationIngestReport:
    """Summary of observation ingestion, zero-fill rejection, and period revisions."""

    total_input: int = 0
    accepted_records: int = 0
    valid_observation_count: int = 0
    zero_fill_invalid_count: int = 0
    inserted_period_keys: list[str] = field(default_factory=list)
    revised_period_keys: list[str] = field(default_factory=list)
    stale_revision_count: int = 0
    stop_window_count: int = 0
    topology_loaded: bool = False
    canonical_alias_map: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_input": self.total_input,
            "accepted_records": self.accepted_records,
            "valid_observation_count": self.valid_observation_count,
            "zero_fill_invalid_count": self.zero_fill_invalid_count,
            "inserted_period_keys": list(self.inserted_period_keys),
            "revised_period_keys": list(self.revised_period_keys),
            "stale_revision_count": self.stale_revision_count,
            "stop_window_count": self.stop_window_count,
            "topology_loaded": self.topology_loaded,
            "canonical_alias_map": dict(self.canonical_alias_map),
        }
