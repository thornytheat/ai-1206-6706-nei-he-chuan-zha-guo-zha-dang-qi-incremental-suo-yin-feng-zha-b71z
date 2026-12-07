"""Public service facade for generation switching, rollback, and stage DAG validation."""

from __future__ import annotations

from typing import Any, Sequence

from barge_lock_index.chamber_stream_in.contracts import NormalizedDeltaSlot
from barge_lock_index.core.lock_wal_store import ConfigCacheRegistry, LockWalStore
from barge_lock_index.draft_grid_seg.service import DraftGridSegmentService
from barge_lock_index.lock_audit_book.service import LockAuditBookService
from barge_lock_index.lock_berth_find.service import LockBerthFindService
from barge_lock_index.lowwater_revoke.service import LowWaterRevokeService

from .contracts import (
    GenerationCommitRequest,
    GenerationSwitchResult,
    RollbackRequest,
    RollbackResult,
    StageEdge,
)
from .generation_coordinator import (
    GenerationCoordinator,
    assert_acyclic_stages,
    find_stage_sccs_iterative,
)


class LockGenSwitchService:
    """Coordinates optimistic-locked generation switches, rollbacks, and cache invalidation."""

    def __init__(
        self,
        store: LockWalStore,
        cache_registry: ConfigCacheRegistry,
        grid_service: DraftGridSegmentService,
        revoke_service: LowWaterRevokeService,
        berth_service: LockBerthFindService,
        audit_service: LockAuditBookService,
        base_config: dict[str, Any] | None = None,
    ) -> None:
        self._store = store
        self._coordinator = GenerationCoordinator(
            store=store,
            cache_registry=cache_registry,
            grid_service=grid_service,
            revoke_service=revoke_service,
            berth_service=berth_service,
            audit_service=audit_service,
            base_config=base_config,
        )

    def current_state(self) -> dict[str, Any]:
        return self._store.get_gen_state()

    def switch_generation(
        self,
        raw_request: dict[str, Any] | GenerationCommitRequest,
        slots: Sequence[NormalizedDeltaSlot],
    ) -> GenerationSwitchResult:
        req = (
            raw_request
            if isinstance(raw_request, GenerationCommitRequest)
            else GenerationCommitRequest.from_dict(raw_request)
        )
        return self._coordinator.switch_generation(req, slots)

    def rollback_generation(
        self,
        raw_request: dict[str, Any] | RollbackRequest,
    ) -> RollbackResult:
        req = (
            raw_request
            if isinstance(raw_request, RollbackRequest)
            else RollbackRequest.from_dict(raw_request)
        )
        return self._coordinator.rollback_generation(req)

    @staticmethod
    def validate_stage_dag(raw_edges: Sequence[list[str] | tuple[str, str] | StageEdge]) -> list[list[str]]:
        edges = [e if isinstance(e, StageEdge) else StageEdge.from_raw(e) for e in raw_edges]
        assert_acyclic_stages(edges)
        return find_stage_sccs_iterative(edges)
