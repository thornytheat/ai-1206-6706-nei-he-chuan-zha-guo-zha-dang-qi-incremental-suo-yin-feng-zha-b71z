"""Public service facade for draft-grid inverted segment building and lookup."""

from __future__ import annotations

from typing import Any, Iterable

from barge_lock_index.chamber_stream_in.contracts import NormalizedDeltaSlot
from barge_lock_index.core.lock_wal_store import ConfigCacheRegistry
from barge_lock_index.lowwater_revoke.service import LowWaterRevokeService

from .contracts import CommittedEpochSegment, GridLookupResult, GridSegmentQuery
from .grid_segment_index import DraftGridSegmentStore


class DraftGridSegmentService:
    """Manages committed draft-grid segments, tombstone filtering, and cache invalidation."""

    def __init__(
        self,
        cache_registry: ConfigCacheRegistry | None = None,
        revoke_service: LowWaterRevokeService | None = None,
        water_level_step_m: str = "0.50",
        draft_step_m: str = "0.25",
        min_water_level_m: str = "1.50",
    ) -> None:
        self._revoke_service = revoke_service
        self._store = DraftGridSegmentStore(
            cache_registry=cache_registry,
            water_level_step_m=water_level_step_m,
            draft_step_m=draft_step_m,
            min_water_level_m=min_water_level_m,
        )

    @property
    def policy_params(self) -> dict[str, str]:
        return self._store.policy_params

    def update_grid_policy(
        self,
        water_level_step_m: str | None = None,
        draft_step_m: str | None = None,
        min_water_level_m: str | None = None,
    ) -> None:
        self._store.update_grid_policy(water_level_step_m, draft_step_m, min_water_level_m)

    def commit_epoch_segment(
        self,
        gen_id: str,
        slots: Iterable[NormalizedDeltaSlot],
        config_hash: str,
    ) -> CommittedEpochSegment:
        """Commit an immutable segment after excluding any active low-water tombstones."""
        slot_list = list(slots)
        dropped_count = 0
        if self._revoke_service is not None:
            active_slots, revoked_ids = self._revoke_service.filter_non_resurrecting(
                slot_list,
                lambda s: (s.canonical_id, s.start_epoch, s.end_epoch, s.slot_id),
            )
            dropped_count = len(revoked_ids)
            slot_list = active_slots
        return self._store.commit_segment(
            gen_id=gen_id,
            slots=slot_list,
            config_hash=config_hash,
            dropped_revoked_count=dropped_count,
        )

    def activate_generation(self, gen_id: str) -> None:
        self._store.set_active_gen(gen_id)

    def get_segment(self, gen_id: str | None = None) -> CommittedEpochSegment | None:
        return self._store.get_segment(gen_id)

    def query_grid(
        self,
        query: GridSegmentQuery,
        gen_id: str | None = None,
        config_hash: str | None = None,
    ) -> GridLookupResult:
        res = self._store.lookup(query, gen_id=gen_id, config_hash=config_hash)
        if self._revoke_service is not None and res.matched_postings:
            filtered: list[tuple[Any, float]] = []
            revoked_count = 0
            for posting, score in res.matched_postings:
                chk = self._revoke_service.check_slot(
                    posting.canonical_id,
                    posting.start_epoch,
                    posting.end_epoch,
                    posting.slot_id,
                )
                if chk.revoked:
                    revoked_count += 1
                else:
                    filtered.append((posting, score))
            res.matched_postings = filtered
            res.revoked_filtered_count = revoked_count
        return res
