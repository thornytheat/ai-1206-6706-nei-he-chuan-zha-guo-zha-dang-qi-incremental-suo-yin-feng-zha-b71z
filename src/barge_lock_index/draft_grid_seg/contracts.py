"""Public data contracts for the draft-grid inverted segment index."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError


@dataclass(frozen=True)
class DraftGridBucketKey:
    """Discrete 2D inverted key combining quantized water-level and draft capacity cells."""

    water_cell: int
    draft_cell: int

    def as_token(self) -> str:
        return f"W{self.water_cell}:D{self.draft_cell}"


@dataclass(frozen=True)
class GridSlotPosting:
    """Immutable posting entry stored inside an epoch segment."""

    slot_id: str
    canonical_id: str
    seq_no: int
    start_epoch: int
    end_epoch: int
    water_level_m: float
    max_draft_m: float
    queue_slack: float
    exposure_pos: int
    hydro_vector: tuple[float, ...]
    water_cell: int
    draft_cell: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "slot_id": self.slot_id,
            "canonical_id": self.canonical_id,
            "seq_no": self.seq_no,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "water_level_m": self.water_level_m,
            "max_draft_m": self.max_draft_m,
            "queue_slack": self.queue_slack,
            "exposure_pos": self.exposure_pos,
            "hydro_vector": list(self.hydro_vector),
            "water_cell": self.water_cell,
            "draft_cell": self.draft_cell,
        }


@dataclass(frozen=True)
class CommittedEpochSegment:
    """Immutable committed inverted segment snapshot bound to a generation and config_hash."""

    gen_id: str
    config_hash: str
    segment_digest: str
    postings_by_bucket: dict[DraftGridBucketKey, tuple[GridSlotPosting, ...]]
    slots_by_id: dict[str, GridSlotPosting]
    dropped_revoked_count: int = 0


@dataclass(frozen=True)
class GridSegmentQuery:
    """Draft-grid lookup parameters for half-open UTC slot window."""

    vessel_draft_m: float
    water_level_m: float
    start_epoch: int
    end_epoch: int

    def __post_init__(self) -> None:
        if self.vessel_draft_m < 0.0 or self.water_level_m <= 0.0:
            raise BadPayloadError("Query vessel_draft_m must be >= 0 and water_level_m > 0")
        if self.start_epoch >= self.end_epoch:
            raise BadPayloadError("Query half-open interval requires start_epoch < end_epoch")


@dataclass
class GridLookupResult:
    """Candidate postings returned from draft-grid inverted segment lookup."""

    gen_id: str
    config_hash: str
    cache_hit: bool
    matched_postings: list[tuple[GridSlotPosting, float]] = field(default_factory=list)
    bucket_keys_scanned: list[str] = field(default_factory=list)
    revoked_filtered_count: int = 0
