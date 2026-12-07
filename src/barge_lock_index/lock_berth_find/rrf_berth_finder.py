"""Reciprocal Rank Fusion (RRF) berth finder with safe cosine and empty-pool handling."""

from __future__ import annotations

import math
from typing import Iterable

from barge_lock_index.core.lock_wal_store import ConfigCacheRegistry, parse_utc_half_open
from barge_lock_index.draft_grid_seg.contracts import GridSegmentQuery, GridSlotPosting
from barge_lock_index.draft_grid_seg.service import DraftGridSegmentService
from barge_lock_index.lowwater_revoke.service import LowWaterRevokeService

from .contracts import (
    BerthSearchQuery,
    BerthSearchResponse,
    CandidateBerthHit,
    RetrievalEvalMetrics,
)


def safe_cosine_similarity(vec_a: Iterable[float], vec_b: Iterable[float]) -> float:
    """Compute cosine similarity safely, returning 0.0 when either vector has near-zero norm."""
    list_a = [float(x) for x in vec_a]
    list_b = [float(x) for x in vec_b]
    if len(list_a) != len(list_b) or not list_a:
        return 0.0
    dot = sum(a * b for a, b in zip(list_a, list_b))
    norm_a = math.sqrt(sum(a * a for a in list_a))
    norm_b = math.sqrt(sum(b * b for b in list_b))
    if norm_a <= 1e-12 or norm_b <= 1e-12:
        return 0.0
    return max(-1.0, min(1.0, dot / (norm_a * norm_b)))


def evaluate_retrieval_safe(
    ranked_slot_ids: list[str],
    relevant_slot_ids: set[str],
    k: int,
) -> RetrievalEvalMetrics:
    """Compute Precision@K, Recall@K, and NDCG@K safely without 0/0 division on empty positives."""
    if k <= 0 or not ranked_slot_ids:
        return RetrievalEvalMetrics(
            status_code="EMPTY_CANDIDATE_POOL",
            precision_at_k=None,
            recall_at_k=None,
            ndcg_at_k=None,
            positive_count=len(relevant_slot_ids),
            empty_positive_queries=1 if not relevant_slot_ids else 0,
            zero_division_guarded=True,
        )
    if not relevant_slot_ids:
        return RetrievalEvalMetrics(
            status_code="NO_RELEVANT_SLOTS",
            precision_at_k=None,
            recall_at_k=None,
            ndcg_at_k=None,
            positive_count=0,
            empty_positive_queries=1,
            zero_division_guarded=True,
        )

    top_slice = ranked_slot_ids[:k]
    hits = [1 if sid in relevant_slot_ids else 0 for sid in top_slice]
    precision = sum(hits) / float(len(top_slice))
    recall = sum(hits) / float(len(relevant_slot_ids))

    dcg = sum(rel / math.log2(idx + 2) for idx, rel in enumerate(hits) if rel > 0)
    ideal_hits = min(len(relevant_slot_ids), len(top_slice))
    idcg = sum(1.0 / math.log2(idx + 2) for idx in range(ideal_hits))
    ndcg = dcg / idcg if idcg > 1e-12 else 0.0
    return RetrievalEvalMetrics(
        status_code="OK",
        precision_at_k=precision,
        recall_at_k=recall,
        ndcg_at_k=ndcg,
        positive_count=len(relevant_slot_ids),
        empty_positive_queries=0,
        zero_division_guarded=True,
    )


class RrfBerthFinder:
    """Two-path RRF retrieval engine backed by DraftGridSegmentService and config-hash cache."""

    SUBSYSTEM_NAME = "lock_berth_find"

    def __init__(
        self,
        grid_service: DraftGridSegmentService,
        revoke_service: LowWaterRevokeService | None = None,
        cache_registry: ConfigCacheRegistry | None = None,
        rrf_k: int = 60,
        weight_grid: float = 1.0,
        weight_hydro: float = 1.0,
    ) -> None:
        self._grid_service = grid_service
        self._revoke_service = revoke_service
        self._cache = cache_registry or ConfigCacheRegistry()
        self._cache.register_subsystem(self.SUBSYSTEM_NAME)
        self.rrf_k = max(1, int(rrf_k))
        self.weight_grid = float(weight_grid)
        self.weight_hydro = float(weight_hydro)

    def update_fusion_params(
        self,
        rrf_k: int | None = None,
        weight_grid: float | None = None,
        weight_hydro: float | None = None,
    ) -> None:
        if rrf_k is not None:
            self.rrf_k = max(1, int(rrf_k))
        if weight_grid is not None:
            self.weight_grid = float(weight_grid)
        if weight_hydro is not None:
            self.weight_hydro = float(weight_hydro)

    def search(
        self,
        query: BerthSearchQuery,
        gen_id: str | None = None,
        config_hash: str | None = None,
    ) -> BerthSearchResponse:
        target_gen = gen_id or self._cache.active_gen_id
        target_hash = config_hash or self._cache.active_config_hash
        start_epoch, end_epoch = parse_utc_half_open(query.start_utc, query.end_utc)
        cache_key = (
            f"d={query.vessel_draft_m:.4f}|w={query.water_level_m:.4f}|"
            f"s={start_epoch}|e={end_epoch}|k={query.top_k}|"
            f"v={','.join(f'{x:.4f}' for x in query.hydro_vector)}|sc={query.grid_score_scale:.4f}"
        )
        cached = self._cache.get(self.SUBSYSTEM_NAME, target_gen, target_hash, cache_key)
        if cached is not None:
            return BerthSearchResponse(
                status_code=cached["status_code"],
                gen_id=target_gen,
                config_hash=target_hash,
                cache_hit=True,
                hits=list(cached["hits"]),
                revoked_filtered_count=int(cached["revoked_filtered_count"]),
                zero_division_guarded=True,
            )

        segment = self._grid_service.get_segment(target_gen)
        grid_query = GridSegmentQuery(
            vessel_draft_m=query.vessel_draft_m,
            water_level_m=query.water_level_m,
            start_epoch=start_epoch,
            end_epoch=end_epoch,
        )
        grid_res = self._grid_service.query_grid(grid_query, gen_id=target_gen, config_hash=target_hash)
        raw_candidates: list[tuple[GridSlotPosting, float]] = [
            (posting, raw_score * query.grid_score_scale)
            for posting, raw_score in grid_res.matched_postings
        ]

        revoked_filtered = int(grid_res.revoked_filtered_count)
        active_candidates: list[tuple[GridSlotPosting, float]] = []
        if self._revoke_service is not None:
            for posting, scaled_score in raw_candidates:
                chk = self._revoke_service.check_slot(
                    posting.canonical_id, posting.start_epoch, posting.end_epoch, posting.slot_id
                )
                if chk.revoked:
                    revoked_filtered += 1
                else:
                    active_candidates.append((posting, scaled_score))
        else:
            active_candidates = raw_candidates

        if not active_candidates:
            had_revoked = (segment is not None and segment.dropped_revoked_count > 0) or revoked_filtered > 0
            status = "ALL_CANDIDATES_REVOKED" if had_revoked else "EMPTY_CANDIDATE_POOL"
            resp = BerthSearchResponse(
                status_code=status,
                gen_id=target_gen,
                config_hash=target_hash,
                cache_hit=False,
                hits=[],
                revoked_filtered_count=revoked_filtered,
                zero_division_guarded=True,
            )
            self._cache.put(
                self.SUBSYSTEM_NAME,
                target_gen,
                target_hash,
                cache_key,
                {"status_code": status, "hits": [], "revoked_filtered_count": revoked_filtered},
            )
            return resp

        grid_ranked = sorted(
            active_candidates,
            key=lambda item: (-item[1], item[0].start_epoch, item[0].slot_id),
        )
        grid_rank_by_slot = {posting.slot_id: idx + 1 for idx, (posting, _) in enumerate(grid_ranked)}
        grid_score_by_slot = {posting.slot_id: score for posting, score in grid_ranked}

        hydro_pairs = [
            (posting, safe_cosine_similarity(query.hydro_vector, posting.hydro_vector))
            for posting, _ in active_candidates
        ]
        hydro_ranked = sorted(
            hydro_pairs,
            key=lambda item: (-item[1], item[0].start_epoch, item[0].slot_id),
        )
        hydro_rank_by_slot = {posting.slot_id: idx + 1 for idx, (posting, _) in enumerate(hydro_ranked)}
        hydro_score_by_slot = {posting.slot_id: cos for posting, cos in hydro_ranked}

        fused_hits: list[CandidateBerthHit] = []
        for posting, _ in active_candidates:
            sid = posting.slot_id
            rg = grid_rank_by_slot[sid]
            rh = hydro_rank_by_slot[sid]
            rrf_val = (self.weight_grid / (self.rrf_k + rg)) + (self.weight_hydro / (self.rrf_k + rh))
            fused_hits.append(
                CandidateBerthHit(
                    slot_id=sid,
                    canonical_id=posting.canonical_id,
                    start_epoch=posting.start_epoch,
                    end_epoch=posting.end_epoch,
                    water_level_m=posting.water_level_m,
                    max_draft_m=posting.max_draft_m,
                    queue_slack=posting.queue_slack,
                    exposure_pos=posting.exposure_pos,
                    grid_raw_score=grid_score_by_slot[sid],
                    hydro_cosine=hydro_score_by_slot[sid],
                    grid_rank=rg,
                    hydro_rank=rh,
                    rrf_score=rrf_val,
                )
            )

        fused_hits.sort(key=lambda h: (-h.rrf_score, h.grid_rank, h.slot_id))
        top_hits = fused_hits[: query.top_k]
        self._cache.put(
            self.SUBSYSTEM_NAME,
            target_gen,
            target_hash,
            cache_key,
            {"status_code": "OK", "hits": list(top_hits), "revoked_filtered_count": revoked_filtered},
        )
        return BerthSearchResponse(
            status_code="OK",
            gen_id=target_gen,
            config_hash=target_hash,
            cache_hit=False,
            hits=top_hits,
            revoked_filtered_count=revoked_filtered,
            zero_division_guarded=True,
        )
