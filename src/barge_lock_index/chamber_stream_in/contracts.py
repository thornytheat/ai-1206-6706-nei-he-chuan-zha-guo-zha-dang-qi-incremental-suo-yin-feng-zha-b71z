"""Public data contracts for chamber delta ingestion and alias canonicalization."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError, parse_utc_half_open


@dataclass(frozen=True)
class AliasPair:
    """Equivalence declaration between two raw chamber labels."""

    left_alias: str
    right_alias: str

    @classmethod
    def from_raw(cls, pair: list[str] | tuple[str, str]) -> "AliasPair":
        if not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise BadPayloadError("Alias pair must contain exactly 2 chamber names")
        left = str(pair[0]).strip()
        right = str(pair[1]).strip()
        if not left or not right:
            raise BadPayloadError("Alias pair names must be non-empty strings")
        return cls(left_alias=left, right_alias=right)


@dataclass(frozen=True)
class ChamberDeltaEvent:
    """Raw chamber schedule delta message before alias canonicalization."""

    chamber_name: str
    seq_no: int
    slot_id: str
    start_utc: str
    end_utc: str
    water_level_m: float
    max_draft_m: float
    queue_slack: float
    exposure_pos: int
    hydro_vector: tuple[float, ...]

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "ChamberDeltaEvent":
        if not isinstance(raw, dict):
            raise BadPayloadError("Delta event must be a JSON object")
        required = ("chamber_name", "seq_no", "slot_id", "start_utc", "end_utc", "water_level_m", "max_draft_m")
        for key in required:
            if key not in raw:
                raise BadPayloadError(f"Missing required delta field: {key}")
        chamber_name = str(raw["chamber_name"]).strip()
        slot_id = str(raw["slot_id"]).strip()
        if not chamber_name or not slot_id:
            raise BadPayloadError("chamber_name and slot_id must be non-empty")
        seq_no = int(raw["seq_no"])
        if seq_no < 0:
            raise BadPayloadError(f"seq_no must be non-negative, got {seq_no}")
        parse_utc_half_open(str(raw["start_utc"]), str(raw["end_utc"]))
        water_level_m = float(raw["water_level_m"])
        max_draft_m = float(raw["max_draft_m"])
        if water_level_m <= 0.0 or max_draft_m < 0.0:
            raise BadPayloadError("water_level_m must be > 0 and max_draft_m >= 0")
        queue_slack = float(raw.get("queue_slack", 0.5))
        exposure_pos = int(raw.get("exposure_pos", 1))
        vec_raw = raw.get("hydro_vector", [0.0] * 8)
        if not isinstance(vec_raw, (list, tuple)) or len(vec_raw) != 8:
            raise BadPayloadError("hydro_vector must contain 8 numeric dimensions")
        return cls(
            chamber_name=chamber_name,
            seq_no=seq_no,
            slot_id=slot_id,
            start_utc=str(raw["start_utc"]),
            end_utc=str(raw["end_utc"]),
            water_level_m=water_level_m,
            max_draft_m=max_draft_m,
            queue_slack=queue_slack,
            exposure_pos=max(1, exposure_pos),
            hydro_vector=tuple(float(v) for v in vec_raw),
        )


@dataclass(frozen=True)
class NormalizedDeltaSlot:
    """Canonicalized chamber schedule slot ready for grid segment indexing."""

    canonical_id: str
    raw_chamber_name: str
    seq_no: int
    slot_id: str
    start_epoch: int
    end_epoch: int
    water_level_m: float
    max_draft_m: float
    queue_slack: float
    exposure_pos: int
    hydro_vector: tuple[float, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_id": self.canonical_id,
            "raw_chamber_name": self.raw_chamber_name,
            "seq_no": self.seq_no,
            "slot_id": self.slot_id,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "water_level_m": self.water_level_m,
            "max_draft_m": self.max_draft_m,
            "queue_slack": self.queue_slack,
            "exposure_pos": self.exposure_pos,
            "hydro_vector": list(self.hydro_vector),
        }


@dataclass
class StreamIngestReport:
    """Summary of chamber stream ingestion, canonicalization, and deduplication."""

    accepted_slots: list[NormalizedDeltaSlot] = field(default_factory=list)
    canonical_alias_map: dict[str, str] = field(default_factory=dict)
    dedup_dropped_count: int = 0
    conflict_seq_keys: list[str] = field(default_factory=list)
    total_input_events: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_input_events": self.total_input_events,
            "accepted_count": len(self.accepted_slots),
            "dedup_dropped_count": self.dedup_dropped_count,
            "conflict_seq_keys": list(self.conflict_seq_keys),
            "canonical_alias_map": dict(self.canonical_alias_map),
            "accepted_slots": [s.to_dict() for s in self.accepted_slots],
        }
