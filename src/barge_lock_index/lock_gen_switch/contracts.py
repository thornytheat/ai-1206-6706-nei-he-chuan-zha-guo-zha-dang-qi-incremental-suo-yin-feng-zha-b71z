"""Public data contracts for generation switching, stage DAG checks, and rollbacks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError


@dataclass(frozen=True)
class StageEdge:
    """Directed dependency edge between two lock index build or validation stages."""

    upstream_stage: str
    downstream_stage: str

    @classmethod
    def from_raw(cls, raw: list[str] | tuple[str, str]) -> "StageEdge":
        if not isinstance(raw, (list, tuple)) or len(raw) != 2:
            raise BadPayloadError("Stage edge must be a 2-element [upstream, downstream] list")
        up = str(raw[0]).strip()
        down = str(raw[1]).strip()
        if not up or not down:
            raise BadPayloadError("Stage edge node names must be non-empty")
        return cls(upstream_stage=up, downstream_stage=down)


@dataclass(frozen=True)
class GenerationCommitRequest:
    """Optimistic-locked request to commit and activate a new schedule index generation."""

    gen_id: str
    expected_gen_version: int
    policy_overrides: dict[str, Any] = field(default_factory=dict)
    stage_edges: tuple[StageEdge, ...] = ()

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "GenerationCommitRequest":
        if not isinstance(raw, dict):
            raise BadPayloadError("Generation switch request must be a JSON object")
        gen_id = str(raw.get("gen_id", "")).strip()
        if not gen_id:
            raise BadPayloadError("gen_id is required")
        if "expected_gen_version" not in raw:
            raise BadPayloadError("expected_gen_version is required for optimistic locking")
        expected_version = int(raw["expected_gen_version"])
        overrides = raw.get("policy_overrides") or {}
        if not isinstance(overrides, dict):
            raise BadPayloadError("policy_overrides must be a JSON object")
        edges = tuple(StageEdge.from_raw(e) for e in (raw.get("stage_edges") or []))
        return cls(
            gen_id=gen_id,
            expected_gen_version=expected_version,
            policy_overrides=dict(overrides),
            stage_edges=edges,
        )


@dataclass(frozen=True)
class RollbackRequest:
    """Optimistic-locked request to roll back to a prior generation while keeping tombstones."""

    target_gen_id: str
    expected_gen_version: int
    reason: str = "lowwater_emergency_rollback"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "RollbackRequest":
        if not isinstance(raw, dict):
            raise BadPayloadError("Rollback request must be a JSON object")
        target_gen_id = str(raw.get("target_gen_id", "")).strip()
        if not target_gen_id:
            raise BadPayloadError("target_gen_id is required")
        if "expected_gen_version" not in raw:
            raise BadPayloadError("expected_gen_version is required for optimistic locking")
        return cls(
            target_gen_id=target_gen_id,
            expected_gen_version=int(raw["expected_gen_version"]),
            reason=str(raw.get("reason", "lowwater_emergency_rollback")).strip() or "lowwater_emergency_rollback",
        )


@dataclass
class GenerationSwitchResult:
    """Outcome of a generation switch including cache invalidations and voucher ID."""

    active_gen_id: str
    active_gen_version: int
    config_hash: str
    invalidated_caches: dict[str, int]
    voucher_id: str
    active_slot_count: int
    dropped_revoked_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_gen_id": self.active_gen_id,
            "active_gen_version": self.active_gen_version,
            "config_hash": self.config_hash,
            "invalidated_caches": dict(self.invalidated_caches),
            "voucher_id": self.voucher_id,
            "active_slot_count": self.active_slot_count,
            "dropped_revoked_count": self.dropped_revoked_count,
        }


@dataclass
class RollbackResult:
    """Outcome of a generation rollback verifying zero tombstone resurrection."""

    rolled_back_to_gen_id: str
    from_gen_id: str
    active_gen_version: int
    config_hash: str
    invalidated_caches: dict[str, int]
    revoked_preserved_count: int
    active_slot_count: int
    voucher: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "rolled_back_to_gen_id": self.rolled_back_to_gen_id,
            "from_gen_id": self.from_gen_id,
            "active_gen_version": self.active_gen_version,
            "config_hash": self.config_hash,
            "invalidated_caches": dict(self.invalidated_caches),
            "revoked_preserved_count": self.revoked_preserved_count,
            "active_slot_count": self.active_slot_count,
            "voucher": dict(self.voucher),
        }
