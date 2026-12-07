"""Independent tests for lock_gen_switch optimistic locking, Tarjan cycle checks, and rollback."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from barge_lock_index.chamber_stream_in import NormalizedDeltaSlot
from barge_lock_index.core import (
    ConfigCacheRegistry,
    ConfigConflictError,
    CycleDependencyError,
    LockWalStore,
    StaleGenerationConflictError,
    StoragePersistenceError,
    parse_utc_half_open,
)
from barge_lock_index.draft_grid_seg import DraftGridSegmentService, GridSegmentQuery
from barge_lock_index.lock_audit_book import LockAuditBookService
from barge_lock_index.lock_berth_find import LockBerthFindService
from barge_lock_index.lock_gen_switch import LockGenSwitchService
from barge_lock_index.lowwater_revoke import LowWaterRevokeService


def _build_gen_stack(db_path: Path):
    store = LockWalStore(db_path)
    state = store.get_gen_state()
    registry = ConfigCacheRegistry(str(state["config_hash"]), str(state["active_gen_id"]))
    revoke = LowWaterRevokeService(store=store)
    grid = DraftGridSegmentService(cache_registry=registry, revoke_service=revoke)
    berth = LockBerthFindService(grid_service=grid, revoke_service=revoke, cache_registry=registry)
    audit = LockAuditBookService(store=store, cache_registry=registry)
    gen = LockGenSwitchService(
        store=store,
        cache_registry=registry,
        grid_service=grid,
        revoke_service=revoke,
        berth_service=berth,
        audit_service=audit,
    )
    return store, registry, revoke, grid, berth, audit, gen


def _slot(slot_id: str, chamber: str, start_iso: str, end_iso: str) -> NormalizedDeltaSlot:
    s, e = parse_utc_half_open(start_iso, end_iso)
    return NormalizedDeltaSlot(
        canonical_id=chamber,
        raw_chamber_name=chamber,
        seq_no=1,
        slot_id=slot_id,
        start_epoch=s,
        end_epoch=e,
        water_level_m=4.8,
        max_draft_m=4.0,
        queue_slack=0.8,
        exposure_pos=1,
        hydro_vector=(0.8,) * 8,
    )


class TestLockGenSwitch(unittest.TestCase):
    def test_stale_generation_switch_rejected_by_optimistic_lock(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, _, _, _, _, gen = _build_gen_stack(Path(tmp) / "wal.sqlite3")
            slots = [_slot("S-1", "LOCK-01-S", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")]
            res = gen.switch_generation({"gen_id": "gen-1", "expected_gen_version": 1}, slots)
            self.assertEqual(res.active_gen_version, 2)

            with self.assertRaises(StaleGenerationConflictError):
                gen.switch_generation({"gen_id": "gen-stale", "expected_gen_version": 1}, slots)

    def test_non_recursive_tarjan_scc_rejects_cycles_and_self_loops(self) -> None:
        with self.assertRaises(CycleDependencyError) as ctx:
            LockGenSwitchService.validate_stage_dag(
                [["ingest", "segment"], ["segment", "tombstone"], ["tombstone", "ingest"]]
            )
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 4)

        with self.assertRaises(CycleDependencyError):
            LockGenSwitchService.validate_stage_dag([["segment", "segment"]])

        sccs = LockGenSwitchService.validate_stage_dag(
            [["ingest", "segment"], ["segment", "publish"]]
        )
        self.assertEqual(sccs, [])

    def test_config_hash_propagation_invalidates_three_modules(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, registry, _, grid, berth, audit, gen = _build_gen_stack(Path(tmp) / "prop.sqlite3")
            slots = [_slot("S-1", "LOCK-03-N", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")]
            r1 = gen.switch_generation({"gen_id": "gen-1", "expected_gen_version": 1}, slots)

            # Warm caches in M2 (draft_grid_seg), M4 (lock_berth_find), and M7 (lock_audit_book)
            s, e = parse_utc_half_open("2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")
            grid.query_grid(GridSegmentQuery(3.0, 4.8, s, e), r1.active_gen_id, r1.config_hash)
            berth.search(
                {
                    "vessel_draft_m": 3.0,
                    "water_level_m": 4.8,
                    "start_utc": "2026-12-06T08:00:00Z",
                    "end_utc": "2026-12-06T09:00:00Z",
                },
                gen_id=r1.active_gen_id,
                config_hash=r1.config_hash,
            )
            audit.get_book(r1.active_gen_id, r1.active_gen_version, r1.config_hash)

            # Switch generation with changed grid policy -> invalidates all 3 downstream modules
            r2 = gen.switch_generation(
                {
                    "gen_id": "gen-2",
                    "expected_gen_version": r1.active_gen_version,
                    "policy_overrides": {"water_level_step_m": "0.25"},
                },
                slots,
            )
            self.assertNotEqual(r1.config_hash, r2.config_hash)
            self.assertGreaterEqual(r2.invalidated_caches["draft_grid_seg"], 1)
            self.assertGreaterEqual(r2.invalidated_caches["lock_berth_find"], 1)
            self.assertGreaterEqual(r2.invalidated_caches["lock_audit_book"], 1)
            self.assertEqual(registry.stats()["active_config_hash"], r2.config_hash)

    def test_rollback_preserves_lowwater_tombstones_zero_resurrection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, revoke, _, berth, _, gen = _build_gen_stack(Path(tmp) / "rb.sqlite3")
            slots = [
                _slot("S-03N-BAD", "LOCK-03-N", "2026-12-06T10:00:00Z", "2026-12-06T11:00:00Z"),
                _slot("S-01S-OK", "LOCK-01-S", "2026-12-06T10:00:00Z", "2026-12-06T11:00:00Z"),
            ]
            r1 = gen.switch_generation({"gen_id": "gen-1", "expected_gen_version": 1}, slots)
            r2 = gen.switch_generation({"gen_id": "gen-2", "expected_gen_version": r1.active_gen_version}, slots)

            # Revoke LOCK-03-N after gen-1 and gen-2 were created
            revoke.revoke_closure(
                {
                    "tombstone_id": "REV-DROUGHT-03N",
                    "chamber_name": "LOCK-03-N",
                    "start_utc": "2026-12-06T10:00:00Z",
                    "end_utc": "2026-12-06T11:00:00Z",
                }
            )
            rb = gen.rollback_generation(
                {"target_gen_id": "gen-1", "expected_gen_version": r2.active_gen_version}
            )
            self.assertEqual(rb.rolled_back_to_gen_id, "gen-1")
            self.assertEqual(rb.revoked_preserved_count, 1)
            self.assertEqual(rb.active_slot_count, 1)

            search_res = berth.search(
                {
                    "vessel_draft_m": 3.0,
                    "water_level_m": 4.8,
                    "start_utc": "2026-12-06T10:00:00Z",
                    "end_utc": "2026-12-06T11:00:00Z",
                },
                gen_id="gen-1",
                config_hash=rb.config_hash,
            )
            self.assertEqual([h.slot_id for h in search_res.hits], ["S-01S-OK"])

    def test_rollback_unknown_generation_raises_config_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, _, _, _, _, gen = _build_gen_stack(Path(tmp) / "err.sqlite3")
            with self.assertRaises(ConfigConflictError):
                gen.rollback_generation({"target_gen_id": "gen-missing", "expected_gen_version": 1})

    def test_stale_rollback_version_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            _, _, _, _, _, _, gen = _build_gen_stack(Path(tmp) / "stalerb.sqlite3")
            slots = [_slot("S-1", "LOCK-01-S", "2026-12-06T08:00:00Z", "2026-12-06T09:00:00Z")]
            r1 = gen.switch_generation({"gen_id": "gen-1", "expected_gen_version": 1}, slots)
            with self.assertRaises(StaleGenerationConflictError):
                gen.rollback_generation(
                    {"target_gen_id": "gen-1", "expected_gen_version": r1.active_gen_version - 1}
                )

    def test_readonly_blocker_file_fallback_raises_clean_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "blocker_file"
            blocker.write_text("not-a-directory", encoding="utf-8")
            with self.assertRaises(StoragePersistenceError) as ctx:
                LockWalStore(blocker / "nested.sqlite3")
            self.assertEqual(ctx.exception.error_code, "ERR_STORAGE_READONLY")


if __name__ == "__main__":
    unittest.main()
