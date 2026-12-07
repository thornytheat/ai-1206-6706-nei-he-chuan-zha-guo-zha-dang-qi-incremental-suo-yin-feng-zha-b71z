"""Public data contracts for low-water drought closure tombstones."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError, parse_utc_half_open


@dataclass(frozen=True)
class LowWaterClosureNotice:
    """Incoming drought or low-water lock closure command."""

    tombstone_id: str
    chamber_name: str
    start_utc: str
    end_utc: str
    slot_id: str = ""
    reason: str = "lowwater_closure"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "LowWaterClosureNotice":
        if not isinstance(raw, dict):
            raise BadPayloadError("Closure notice must be a JSON object")
        for key in ("tombstone_id", "chamber_name", "start_utc", "end_utc"):
            if key not in raw:
                raise BadPayloadError(f"Missing required closure field: {key}")
        tid = str(raw["tombstone_id"]).strip()
        chamber = str(raw["chamber_name"]).strip()
        if not tid or not chamber:
            raise BadPayloadError("tombstone_id and chamber_name must be non-empty")
        parse_utc_half_open(str(raw["start_utc"]), str(raw["end_utc"]))
        return cls(
            tombstone_id=tid,
            chamber_name=chamber,
            start_utc=str(raw["start_utc"]),
            end_utc=str(raw["end_utc"]),
            slot_id=str(raw.get("slot_id", "")).strip(),
            reason=str(raw.get("reason", "lowwater_closure")).strip() or "lowwater_closure",
        )


@dataclass(frozen=True)
class RevocationTombstone:
    """Immutable monotonic tombstone record."""

    tombstone_id: str
    canonical_id: str
    start_epoch: int
    end_epoch: int
    revoke_epoch: int
    slot_id: str = ""
    reason: str = "lowwater_closure"

    def to_dict(self) -> dict[str, Any]:
        return {
            "tombstone_id": self.tombstone_id,
            "canonical_id": self.canonical_id,
            "start_epoch": self.start_epoch,
            "end_epoch": self.end_epoch,
            "revoke_epoch": self.revoke_epoch,
            "slot_id": self.slot_id,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class RevocationCheckResult:
    """Decision record indicating whether a slot is blocked by a tombstone."""

    revoked: bool
    matched_tombstone_ids: tuple[str, ...] = ()
    revoke_epoch: int = 0


@dataclass
class TombstoneSnapshot:
    """Summary of active tombstones at a given monotonic revoke epoch."""

    latest_revoke_epoch: int
    tombstones: list[RevocationTombstone] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "latest_revoke_epoch": self.latest_revoke_epoch,
            "tombstone_count": len(self.tombstones),
            "tombstones": [t.to_dict() for t in self.tombstones],
        }
