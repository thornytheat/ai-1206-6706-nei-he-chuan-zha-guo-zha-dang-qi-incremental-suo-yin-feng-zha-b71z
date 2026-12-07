"""Versioned observation ledger: period-keyed revisions, zero-fill accounting, WAL persistence.

The revision identity is the same physical measurement period
``(canonical_id, start_epoch, end_epoch)``. A late supplement for that period
replaces the current revision (and is appended to the WAL revision history), so
every re-query reads the newest state and recomputes ranking and CI together.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.core.lock_wal_store import BadPayloadError, LockWalStore

from .contracts import ObservationRecord, StopMeasureWindow


@dataclass
class PeriodRevisionState:
    """Current revision and archived revisions of one chamber period."""

    period_key: str
    canonical_id: str
    start_epoch: int
    end_epoch: int
    current: ObservationRecord
    history: list[ObservationRecord] = field(default_factory=list)


class ObservationLedger:
    """In-memory current observation state optionally backed by SQLite WAL."""

    def __init__(
        self,
        store: LockWalStore | None = None,
        seed_records: list[ObservationRecord] | None = None,
        seed_windows: list[StopMeasureWindow] | None = None,
    ) -> None:
        self._lock = threading.RLock()
        self._store = store
        self._periods: dict[str, PeriodRevisionState] = {}
        self._windows: dict[str, StopMeasureWindow] = {}
        self._display_names: dict[str, str] = {}
        self._data_version = 0

        if store is not None:
            for row in store.load_observation_records():
                payload = row.get("payload") or {}
                record = ObservationRecord.from_dict(payload, canonical_id=str(row["canonical_id"]))
                state = PeriodRevisionState(
                    period_key=record.period_key,
                    canonical_id=record.canonical_id,
                    start_epoch=record.start_epoch,
                    end_epoch=record.end_epoch,
                    current=record,
                    history=[record],
                )
                self._periods[record.period_key] = state
                if record.chamber_name:
                    self._display_names.setdefault(record.canonical_id, record.chamber_name)
            for row in store.load_stop_windows():
                window = StopMeasureWindow(
                    window_id=str(row["window_id"]),
                    canonical_id=str(row["canonical_id"]),
                    start_epoch=int(row["start_epoch"]),
                    end_epoch=int(row["end_epoch"]),
                    start_utc="",
                    end_utc="",
                    reason=str(row.get("reason", "stop_measurement")),
                )
                self._windows[window.window_id] = window

        for record in seed_records or []:
            self._apply_record(record, persist=False)
        for window in seed_windows or []:
            self._windows[window.window_id] = window
            if store is not None:
                store.insert_stop_window(window.to_dict())

    @property
    def data_version(self) -> int:
        with self._lock:
            return self._data_version

    def _bump_version(self) -> None:
        self._data_version += 1

    def display_name(self, canonical_id: str) -> str:
        with self._lock:
            return self._display_names.get(canonical_id, canonical_id)

    def remember_name(self, canonical_id: str, raw_name: str) -> None:
        if raw_name and raw_name != canonical_id:
            self._display_names.setdefault(canonical_id, raw_name)

    def ingest(self, record: ObservationRecord) -> tuple[ObservationRecord, str]:
        """Apply one record revision.

        Returns ``(current_record, outcome)`` where outcome is one of
        ``inserted``, ``revised``, ``idempotent``, ``stale_rejected``.
        """
        with self._lock:
            self.remember_name(record.canonical_id, record.chamber_name)
            return self._apply_record(record, persist=True)

    def _apply_record(self, record: ObservationRecord, persist: bool) -> tuple[ObservationRecord, str]:
        key = record.period_key
        state = self._periods.get(key)
        if state is None:
            state = PeriodRevisionState(
                period_key=key,
                canonical_id=record.canonical_id,
                start_epoch=record.start_epoch,
                end_epoch=record.end_epoch,
                current=record,
                history=[record],
            )
            self._periods[key] = state
            outcome = "inserted"
        else:
            if record.revision_no < state.current.revision_no:
                # A late-arriving older revision must not overwrite newer supplement data.
                return state.current, "stale_rejected"
            if (
                record.revision_no == state.current.revision_no
                and self._same_measurement(record, state.current)
            ):
                return state.current, "idempotent"
            if record.revision_no == state.current.revision_no:
                # Same revision number with new payload is treated as a corrected revision
                # only when the caller explicitly bumps; otherwise accept as revision anyway
                # because arrival order within a batch is not a reliable version source.
                record = ObservationRecord(
                    **{**record.__dict__, "revision_no": state.current.revision_no + 1}
                )
            state.history.append(record)
            state.current = record
            outcome = "revised"

        if persist and self._store is not None:
            self._store.upsert_observation_revision(
                current={
                    "period_key": key,
                    "canonical_id": record.canonical_id,
                    "start_epoch": record.start_epoch,
                    "end_epoch": record.end_epoch,
                    "revision_no": record.revision_no,
                    "record_id": record.record_id,
                    "source": record.source,
                    "payload": record.to_payload(),
                    "updated_at_utc": None,
                },
                history={
                    "period_key": key,
                    "canonical_id": record.canonical_id,
                    "revision_no": record.revision_no,
                    "payload": record.to_payload(),
                    "arrived_at_utc": record.arrived_at_utc,
                },
            )
        self._bump_version()
        return record, outcome

    @staticmethod
    def _same_measurement(a: ObservationRecord, b: ObservationRecord) -> bool:
        return (
            abs(a.water_level_m - b.water_level_m) <= 1e-12
            and (a.measured_depth_m or 0.0) == (b.measured_depth_m or 0.0)
            and (a.max_draft_m or 0.0) == (b.max_draft_m or 0.0)
            and a.source == b.source
        )

    def add_stop_window(self, window: StopMeasureWindow) -> bool:
        with self._lock:
            existed = window.window_id in self._windows
            self._windows[window.window_id] = window
            if self._store is not None:
                self._store.insert_stop_window(window.to_dict())
            if not existed:
                self._bump_version()
            return not existed

    def stop_windows(self, canonical_id: str | None = None) -> list[StopMeasureWindow]:
        with self._lock:
            items = list(self._windows.values())
        if canonical_id is not None:
            items = [w for w in items if w.canonical_id == canonical_id]
        return sorted(items, key=lambda w: (w.start_epoch, w.window_id))

    def all_stop_windows(self) -> list[StopMeasureWindow]:
        return self.stop_windows()

    def records_for_chamber(self, canonical_id: str) -> list[ObservationRecord]:
        with self._lock:
            return [
                state.current
                for state in self._periods.values()
                if state.canonical_id == canonical_id
            ]

    def all_current_records(self) -> list[ObservationRecord]:
        with self._lock:
            return [state.current for state in self._periods.values()]

    def revision_history(self, period_key: str) -> list[ObservationRecord]:
        with self._lock:
            state = self._periods.get(period_key)
            return list(state.history) if state else []

    def summary(self) -> dict[str, Any]:
        with self._lock:
            records = [s.current for s in self._periods.values()]
            valid = sum(1 for r in records if r.is_valid_observation())
            zero = len(records) - valid
            return {
                "period_count": len(self._periods),
                "current_record_count": len(records),
                "valid_count": valid,
                "zero_fill_invalid_count": zero,
                "stop_window_count": len(self._windows),
                "data_version": self._data_version,
            }
