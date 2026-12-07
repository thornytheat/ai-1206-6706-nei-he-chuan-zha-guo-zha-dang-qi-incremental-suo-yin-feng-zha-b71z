"""Public data contracts for multi-path RRF berth retrieval and safe empty-pool metrics."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError, parse_utc_half_open


@dataclass(frozen=True)
class BerthSearchQuery:
    """Multi-path berth lookup request across draft-grid and hydrodynamic similarity."""

    vessel_draft_m: float
    water_level_m: float
    start_utc: str
    end_utc: str
    top_k: int = 5
    hydro_vector: tuple[float, ...] = (0.0,) * 8
    grid_score_scale: float = 1.0

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "BerthSearchQuery":
        if not isinstance(raw, dict):
            raise BadPayloadError("Search query must be a JSON object")
        for key in ("vessel_draft_m", "water_level_m", "start_utc", "end_utc"):
            if key not in raw:
                raise BadPayloadError(f"Missing required query field: {key}")
        parse_utc_half_open(str(raw["start_utc"]), str(raw["end_utc"]))
        vessel_draft_m = float(raw["vessel_draft_m"])
        water_level_m = float(raw["water_level_m"])
        top_k = int(raw.get("top_k", 5))
        if vessel_draft_m < 0.0 or water_level_m <= 0.0 or top_k <= 0:
            raise BadPayloadError("vessel_draft_m >= 0, water_level_m > 0, and top_k > 0 required")
        vec = raw.get("hydro_vector", [0.0] * 8)
        if not isinstance(vec, (list, tuple)) or len(vec) != 8:
            raise BadPayloadError("hydro_vector must have 8 dimensions")
        scale = float(raw.get("grid_score_scale", 1.0))
        if scale <= 0.0:
            raise BadPayloadError("grid_score_scale must be positive")
        return cls(
            vessel_draft_m=vessel_draft_m,
            water_level_m=water_level_m,
            start_utc=str(raw["start_utc"]),
            end_utc=str(raw["end_utc"]),
            top_k=top_k,
            hydro_vector=tuple(float(x) for x in vec),
            grid_score_scale=scale,
        )


@dataclass(frozen=True)
class CandidateBerthHit:
    """Fused candidate berth record produced by multi-path RRF retrieval."""

    slot_id: str
    canonical_id: str
    start_epoch: int
    end_epoch: int
    water_level_m: float
    max_draft_m: float
    queue_slack: float
    exposure_pos: int
    grid_raw_score: float
    hydro_cosine: float
    grid_rank: int
    hydro_rank: int
    rrf_score: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "canonical_id": self.canonical_id,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "water_level_m": self.water_level_m,
            "max_draft_m": self.max_draft_m,
            "queue_slack": self.queue_slack,
            "exposure_pos": self.exposure_pos,
            "grid_raw_score": self.grid_raw_score,
            "hydro_cosine": self.hydro_cosine,
            "grid_rank": self.grid_rank,
            "hydro_rank": self.hydro_rank,
            "rrf_score": self.rrf_score,
        }


@dataclass(frozen=True)
class RetrievalEvalMetrics:
    """Offline evaluation metrics with explicit empty-positive and zero-division guards."""

    status_code: str
    precision_at_k: float | None
    recall_at_k: float | None
    ndcg_at_k: float | None
    positive_count: int
    empty_positive_queries: int
    zero_division_guarded: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "precision_at_k": self.precision_at_k,
            "recall_at_k": self.recall_at_k,
            "ndcg_at_k": self.ndcg_at_k,
            "positive_count": self.positive_count,
            "empty_positive_queries": self.empty_positive_queries,
            "zero_division_guarded": self.zero_division_guarded,
        }


@dataclass
class BerthSearchResponse:
    """Result envelope returned by LockBerthFindService."""

    status_code: str
    gen_id: str
    config_hash: str
    cache_hit: bool
    hits: list[CandidateBerthHit] = field(default_factory=list)
    revoked_filtered_count: int = 0
    zero_division_guarded: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "gen_id": self.gen_id,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "hit_count": len(self.hits),
            "revoked_filtered_count": self.revoked_filtered_count,
            "zero_division_guarded": self.zero_division_guarded,
            "hits": [h.to_dict() for h in self.hits],
        }
