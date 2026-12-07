"""Monotonic low-water closure tombstone ledger and strict half-open window matcher."""

from __future__ import annotations

from typing import Iterable, TypeVar

from barge_lock_index.core.lock_wal_store import (
    RevokedSlotError,
    intervals_overlap,
    parse_utc_half_open,
)

from .contracts import (
    LowWaterClosureNotice,
    RevocationCheckResult,
    RevocationTombstone,
    TombstoneSnapshot,
)

SlotT = TypeVar("SlotT")


class ClosureTombstoneLedger:
    """Maintains monotonic low-water closure tombstones that never resurrect across rollbacks."""

    def __init__(self, initial_tombstones: Iterable[RevocationTombstone] = ()) -> None:
        self._tombstones: dict[str, RevocationTombstone] = {}
        self._latest_epoch: int = 0
        for item in initial_tombstones:
            self._tombstones[item.tombstone_id] = item
            if item.revoke_epoch > self._latest_epoch:
                self._latest_epoch = item.revoke_epoch

    @property
    def latest_revoke_epoch(self) -> int:
        return self._latest_epoch

    def issue_closure(
        self,
        notice: LowWaterClosureNotice,
        canonical_chamber_id: str,
        assigned_epoch: int | None = None,
    ) -> RevocationTombstone:
        """Record a new low-water closure tombstone at a strictly monotonic revoke_epoch."""
        existing = self._tombstones.get(notice.tombstone_id)
        if existing is not None:
            return existing
        start_epoch, end_epoch = parse_utc_half_open(notice.start_utc, notice.end_utc)
        next_epoch = assigned_epoch if assigned_epoch is not None else self._latest_epoch + 1
        if next_epoch <= self._latest_epoch:
            next_epoch = self._latest_epoch + 1
        self._latest_epoch = next_epoch
        tombstone = RevocationTombstone(
            tombstone_id=notice.tombstone_id,
            canonical_id=canonical_chamber_id,
            start_epoch=start_epoch,
            end_epoch=end_epoch,
            revoke_epoch=next_epoch,
            slot_id=notice.slot_id,
            reason=notice.reason,
        )
        self._tombstones[tombstone.tombstone_id] = tombstone
        return tombstone

    def check_slot(
        self,
        canonical_id: str,
        start_epoch: int,
        end_epoch: int,
        slot_id: str = "",
    ) -> RevocationCheckResult:
        """Check if a slot overlaps any closure [start, end) window or matches a revoked slot_id."""
        matched: list[str] = []
        max_epoch = 0
        for t in self._tombstones.values():
            if t.canonical_id != canonical_id:
                continue
            slot_match = bool(t.slot_id and slot_id and t.slot_id == slot_id)
            window_match = intervals_overlap(start_epoch, end_epoch, t.start_epoch, t.end_epoch)
            if slot_match or window_match:
                matched.append(t.tombstone_id)
                if t.revoke_epoch > max_epoch:
                    max_epoch = t.revoke_epoch
        matched.sort()
        return RevocationCheckResult(
            revoked=bool(matched),
            matched_tombstone_ids=tuple(matched),
            revoke_epoch=max_epoch,
        )

    def assert_not_revoked(
        self,
        canonical_id: str,
        start_epoch: int,
        end_epoch: int,
        slot_id: str = "",
    ) -> None:
        check = self.check_slot(canonical_id, start_epoch, end_epoch, slot_id)
        if check.revoked:
            raise RevokedSlotError(
                f"Slot {slot_id or canonical_id} blocked by tombstones: {', '.join(check.matched_tombstone_ids)}"
            )

    def filter_active_slots(
        self,
        slots: Iterable[SlotT],
        extractor: callable,
    ) -> tuple[list[SlotT], list[str]]:
        """Filter out any slot covered by active tombstones; returns (active, revoked_slot_ids)."""
        active: list[SlotT] = []
        revoked_ids: list[str] = []
        for item in slots:
            canonical_id, start_epoch, end_epoch, slot_id = extractor(item)
            res = self.check_slot(canonical_id, start_epoch, end_epoch, slot_id)
            if res.revoked:
                revoked_ids.append(slot_id)
            else:
                active.append(item)
        return active, revoked_ids

    def snapshot(self) -> TombstoneSnapshot:
        ordered = sorted(
            self._tombstones.values(),
            key=lambda t: (t.revoke_epoch, t.tombstone_id),
        )
        return TombstoneSnapshot(
            latest_revoke_epoch=self._latest_epoch,
            tombstones=ordered,
        )
