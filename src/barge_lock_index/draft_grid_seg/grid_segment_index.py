"""Immutable draft/water-level inverted grid segment builder and config-hash query cache."""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal, ROUND_FLOOR
from typing import Iterable

from barge_lock_index.chamber_stream_in.contracts import NormalizedDeltaSlot
from barge_lock_index.core.lock_wal_store import (
    ConfigCacheRegistry,
    canonical_config_hash,
    intervals_overlap,
)

from .contracts import (
    CommittedEpochSegment,
    DraftGridBucketKey,
    GridLookupResult,
    GridSegmentQuery,
    GridSlotPosting,
)


def quantize_grid_cell(value: float, origin: str, step: str) -> int:
    """Quantize continuous meter measurements into integer grid indices using exact Decimal floor."""
    dec_val = Decimal(str(value))
    dec_origin = Decimal(origin)
    dec_step = Decimal(step)
    if dec_step <= Decimal("0"):
        raise ValueError("Grid quantization step must be positive")
    scaled = ((dec_val - dec_origin) / dec_step).to_integral_value(rounding=ROUND_FLOOR)
    return int(scaled)


class DraftGridSegmentStore:
    """Builds and queries immutable epoch segments with ConfigCacheRegistry invalidation."""

    SUBSYSTEM_NAME = "draft_grid_seg"

    def __init__(
        self,
        cache_registry: ConfigCacheRegistry | None = None,
        water_level_step_m: str = "0.50",
        draft_step_m: str = "0.25",
        min_water_level_m: str = "1.50",
    ) -> None:
        self._cache = cache_registry or ConfigCacheRegistry()
        self._cache.register_subsystem(self.SUBSYSTEM_NAME)
        self._water_step = water_level_step_m
        self._draft_step = draft_step_m
        self._min_water = min_water_level_m
        self._segments: dict[str, CommittedEpochSegment] = {}
        self._active_gen_id: str = "gen-0"

    @property
    def policy_params(self) -> dict[str, str]:
        return {
            "water_level_step_m": self._water_step,
            "draft_step_m": self._draft_step,
            "min_water_level_m": self._min_water,
        }

    def update_grid_policy(
        self,
        water_level_step_m: str | None = None,
        draft_step_m: str | None = None,
        min_water_level_m: str | None = None,
    ) -> None:
        if water_level_step_m is not None:
            self._water_step = str(water_level_step_m)
        if draft_step_m is not None:
            self._draft_step = str(draft_step_m)
        if min_water_level_m is not None:
            self._min_water = str(min_water_level_m)

    def commit_segment(
        self,
        gen_id: str,
        slots: Iterable[NormalizedDeltaSlot],
        config_hash: str,
        dropped_revoked_count: int = 0,
    ) -> CommittedEpochSegment:
        """Build an immutable inverted grid segment for the target generation."""
        buckets: dict[DraftGridBucketKey, list[GridSlotPosting]] = defaultdict(list)
        slots_by_id: dict[str, GridSlotPosting] = {}

        for slot in slots:
            w_cell = quantize_grid_cell(slot.water_level_m, self._min_water, self._water_step)
            d_cell = quantize_grid_cell(slot.max_draft_m, "0.0", self._draft_step)
            key = DraftGridBucketKey(water_cell=w_cell, draft_cell=d_cell)
            posting = GridSlotPosting(
                slot_id=slot.slot_id,
                canonical_id=slot.canonical_id,
                seq_no=slot.seq_no,
                start_epoch=slot.start_epoch,
                end_epoch=slot.end_epoch,
                water_level_m=slot.water_level_m,
                max_draft_m=slot.max_draft_m,
                queue_slack=slot.queue_slack,
                exposure_pos=slot.exposure_pos,
                hydro_vector=slot.hydro_vector,
                water_cell=w_cell,
                draft_cell=d_cell,
            )
            buckets[key].append(posting)
            slots_by_id[posting.slot_id] = posting

        frozen_buckets = {
            k: tuple(sorted(v, key=lambda p: (p.canonical_id, p.start_epoch, p.slot_id)))
            for k, v in sorted(buckets.items(), key=lambda kv: (kv[0].water_cell, kv[0].draft_cell))
        }
        digest = canonical_config_hash(
            {
                "gen_id": gen_id,
                "config_hash": config_hash,
                "slot_ids": sorted(slots_by_id.keys()),
                "policy": self.policy_params,
            }
        )
        segment = CommittedEpochSegment(
            gen_id=gen_id,
            config_hash=config_hash,
            segment_digest=digest,
            postings_by_bucket=frozen_buckets,
            slots_by_id=slots_by_id,
            dropped_revoked_count=dropped_revoked_count,
        )
        self._segments[gen_id] = segment
        self._active_gen_id = gen_id
        return segment

    def get_segment(self, gen_id: str | None = None) -> CommittedEpochSegment | None:
        target = gen_id or self._active_gen_id
        return self._segments.get(target)

    def set_active_gen(self, gen_id: str) -> None:
        self._active_gen_id = gen_id

    def lookup(
        self,
        query: GridSegmentQuery,
        gen_id: str | None = None,
        config_hash: str | None = None,
    ) -> GridLookupResult:
        """Scan inverted draft/water buckets with strict [start, end) overlap and config-hash caching."""
        target_gen = gen_id or self._active_gen_id
        target_hash = config_hash or self._cache.active_config_hash
        cache_key = (
            f"d={query.vessel_draft_m:.4f}|w={query.water_level_m:.4f}|"
            f"s={query.start_epoch}|e={query.end_epoch}"
        )
        cached = self._cache.get(self.SUBSYSTEM_NAME, target_gen, target_hash, cache_key)
        if cached is not None:
            return GridLookupResult(
                gen_id=target_gen,
                config_hash=target_hash,
                cache_hit=True,
                matched_postings=list(cached["matched"]),
                bucket_keys_scanned=list(cached["buckets"]),
            )

        segment = self._segments.get(target_gen)
        if segment is None:
            return GridLookupResult(gen_id=target_gen, config_hash=target_hash, cache_hit=False)

        min_draft_cell = quantize_grid_cell(query.vessel_draft_m, "0.0", self._draft_step)
        target_water_cell = quantize_grid_cell(query.water_level_m, self._min_water, self._water_step)

        matched: list[tuple[GridSlotPosting, float]] = []
        scanned_tokens: list[str] = []

        for bucket_key, postings in segment.postings_by_bucket.items():
            if bucket_key.draft_cell < min_draft_cell:
                continue
            scanned_tokens.append(bucket_key.as_token())
            for posting in postings:
                if posting.max_draft_m + 1e-12 < query.vessel_draft_m:
                    continue
                if not intervals_overlap(
                    posting.start_epoch, posting.end_epoch, query.start_epoch, query.end_epoch
                ):
                    continue
                draft_margin = max(0.0, posting.max_draft_m - query.vessel_draft_m)
                water_gap = abs(posting.water_level_m - query.water_level_m)
                cell_bonus = 1.0 / (1.0 + abs(bucket_key.water_cell - target_water_cell))
                raw_score = 10.0 * draft_margin + 5.0 * cell_bonus - 1.5 * water_gap + 2.0 * posting.queue_slack
                matched.append((posting, raw_score))

        matched.sort(key=lambda item: (-item[1], item[0].start_epoch, item[0].slot_id))
        self._cache.put(
            self.SUBSYSTEM_NAME,
            target_gen,
            target_hash,
            cache_key,
            {"matched": list(matched), "buckets": list(scanned_tokens)},
        )
        return GridLookupResult(
            gen_id=target_gen,
            config_hash=target_hash,
            cache_hit=False,
            matched_postings=matched,
            bucket_keys_scanned=scanned_tokens,
        )
