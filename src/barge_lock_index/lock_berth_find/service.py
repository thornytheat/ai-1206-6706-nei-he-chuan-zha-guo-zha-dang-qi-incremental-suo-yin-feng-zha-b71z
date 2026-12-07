"""Public service facade for multi-path RRF berth retrieval and safe evaluation."""

from __future__ import annotations

from typing import Any

from barge_lock_index.core.lock_wal_store import ConfigCacheRegistry
from barge_lock_index.draft_grid_seg.service import DraftGridSegmentService
from barge_lock_index.lowwater_revoke.service import LowWaterRevokeService

from .contracts import BerthSearchQuery, BerthSearchResponse, RetrievalEvalMetrics
from .rrf_berth_finder import RrfBerthFinder, evaluate_retrieval_safe, safe_cosine_similarity


class LockBerthFindService:
    """Coordinates multi-path draft-grid and hydrodynamic RRF berth candidate lookup."""

    def __init__(
        self,
        grid_service: DraftGridSegmentService,
        revoke_service: LowWaterRevokeService | None = None,
        cache_registry: ConfigCacheRegistry | None = None,
        rrf_k: int = 60,
        weight_grid: float = 1.0,
        weight_hydro: float = 1.0,
    ) -> None:
        self._finder = RrfBerthFinder(
            grid_service=grid_service,
            revoke_service=revoke_service,
            cache_registry=cache_registry,
            rrf_k=rrf_k,
            weight_grid=weight_grid,
            weight_hydro=weight_hydro,
        )

    def update_fusion_params(
        self,
        rrf_k: int | None = None,
        weight_grid: float | None = None,
        weight_hydro: float | None = None,
    ) -> None:
        self._finder.update_fusion_params(
            rrf_k=rrf_k,
            weight_grid=weight_grid,
            weight_hydro=weight_hydro,
        )

    def search(
        self,
        raw_query: dict[str, Any] | BerthSearchQuery,
        gen_id: str | None = None,
        config_hash: str | None = None,
    ) -> BerthSearchResponse:
        query = raw_query if isinstance(raw_query, BerthSearchQuery) else BerthSearchQuery.from_dict(raw_query)
        return self._finder.search(query, gen_id=gen_id, config_hash=config_hash)

    @staticmethod
    def evaluate_ranking(
        ranked_slot_ids: list[str],
        relevant_slot_ids: set[str],
        k: int = 5,
    ) -> RetrievalEvalMetrics:
        return evaluate_retrieval_safe(ranked_slot_ids, relevant_slot_ids, k)

    @staticmethod
    def cosine_similarity(vec_a: list[float] | tuple[float, ...], vec_b: list[float] | tuple[float, ...]) -> float:
        return safe_cosine_similarity(vec_a, vec_b)
