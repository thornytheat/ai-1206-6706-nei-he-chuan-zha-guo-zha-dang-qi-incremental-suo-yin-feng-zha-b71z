"""Public service facade for low-water drought revocation and tombstone enforcement."""

from __future__ import annotations

from typing import Any, Callable, Iterable, TypeVar

from barge_lock_index.core.lock_wal_store import LockWalStore

from .closure_tombstone import ClosureTombstoneLedger
from .contracts import (
    LowWaterClosureNotice,
    RevocationCheckResult,
    RevocationTombstone,
    TombstoneSnapshot,
)

SlotT = TypeVar("SlotT")


class LowWaterRevokeService:
    """Issues drought closures, synchronizes WAL tombstones, and prevents slot resurrection."""

    def __init__(self, store: LockWalStore | None = None) -> None:
        self._store = store
        initial: list[RevocationTombstone] = []
        if store is not None:
            for row in store.load_tombstones():
                initial.append(
                    RevocationTombstone(
                        tombstone_id=row["tombstone_id"],
                        canonical_id=row["canonical_id"],
                        start_epoch=int(row["start_epoch"]),
                        end_epoch=int(row["end_epoch"]),
                        revoke_epoch=int(row["revoke_epoch"]),
                        slot_id=row.get("slot_id", ""),
                        reason=row.get("reason", "lowwater_closure"),
                    )
                )
        self._ledger = ClosureTombstoneLedger(initial_tombstones=initial)

    @property
    def latest_revoke_epoch(self) -> int:
        return self._ledger.latest_revoke_epoch

    def revoke_closure(
        self,
        raw_notice: dict[str, Any],
        canonical_chamber_id: str | None = None,
    ) -> RevocationTombstone:
        """Issue and persist a low-water closure tombstone."""
        notice = LowWaterClosureNotice.from_dict(raw_notice)
        resolved_chamber = canonical_chamber_id or notice.chamber_name
        assigned_epoch: int | None = None
        if self._store is not None:
            temp = self._ledger.issue_closure(notice, resolved_chamber)
            assigned_epoch = self._store.append_tombstone(temp.to_dict())
            # Update stored epoch if WAL assigned a higher value
            if assigned_epoch != temp.revoke_epoch:
                self._ledger = ClosureTombstoneLedger(
                    [
                        RevocationTombstone(
                            tombstone_id=row["tombstone_id"],
                            canonical_id=row["canonical_id"],
                            start_epoch=int(row["start_epoch"]),
                            end_epoch=int(row["end_epoch"]),
                            revoke_epoch=int(row["revoke_epoch"]),
                            slot_id=row.get("slot_id", ""),
                            reason=row.get("reason", "lowwater_closure"),
                        )
                        for row in self._store.load_tombstones()
                    ]
                )
                return self._ledger.snapshot().tombstones[-1]
            return temp
        return self._ledger.issue_closure(notice, resolved_chamber, assigned_epoch=assigned_epoch)

    def check_slot(
        self,
        canonical_id: str,
        start_epoch: int,
        end_epoch: int,
        slot_id: str = "",
    ) -> RevocationCheckResult:
        return self._ledger.check_slot(canonical_id, start_epoch, end_epoch, slot_id)

    def assert_not_revoked(
        self,
        canonical_id: str,
        start_epoch: int,
        end_epoch: int,
        slot_id: str = "",
    ) -> None:
        self._ledger.assert_not_revoked(canonical_id, start_epoch, end_epoch, slot_id)

    def filter_non_resurrecting(
        self,
        slots: Iterable[SlotT],
        extractor: Callable[[SlotT], tuple[str, int, int, str]],
    ) -> tuple[list[SlotT], list[str]]:
        return self._ledger.filter_active_slots(slots, extractor)

    def snapshot(self) -> TombstoneSnapshot:
        return self._ledger.snapshot()
