"""Iterative Tarjan SCC cycle detection and optimistic WAL generation coordinator."""

from __future__ import annotations

from collections import defaultdict
from typing import Any, Sequence

from barge_lock_index.chamber_stream_in.contracts import NormalizedDeltaSlot
from barge_lock_index.core.lock_wal_store import (
    ConfigCacheRegistry,
    ConfigConflictError,
    CycleDependencyError,
    LockWalStore,
    canonical_config_hash,
)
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


def find_stage_sccs_iterative(edges: Sequence[StageEdge]) -> list[list[str]]:
    """Non-recursive Tarjan strongly connected components algorithm over stage dependency edges."""
    adj: dict[str, list[str]] = defaultdict(list)
    nodes: set[str] = set()
    self_loops: set[str] = set()

    for edge in edges:
        nodes.add(edge.upstream_stage)
        nodes.add(edge.downstream_stage)
        adj[edge.upstream_stage].append(edge.downstream_stage)
        if edge.upstream_stage == edge.downstream_stage:
            self_loops.add(edge.upstream_stage)

    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    tarjan_stack: list[str] = []
    sccs: list[list[str]] = []

    for start_node in sorted(nodes):
        if start_node in indices:
            continue
        call_stack: list[tuple[str, int]] = [(start_node, 0)]
        indices[start_node] = index_counter
        lowlink[start_node] = index_counter
        index_counter += 1
        tarjan_stack.append(start_node)
        on_stack.add(start_node)

        while call_stack:
            v, neighbor_idx = call_stack[-1]
            neighbors = adj.get(v, ())
            if neighbor_idx < len(neighbors):
                call_stack[-1] = (v, neighbor_idx + 1)
                w = neighbors[neighbor_idx]
                if w not in indices:
                    indices[w] = index_counter
                    lowlink[w] = index_counter
                    index_counter += 1
                    tarjan_stack.append(w)
                    on_stack.add(w)
                    call_stack.append((w, 0))
                elif w in on_stack:
                    lowlink[v] = min(lowlink[v], indices[w])
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    lowlink[parent] = min(lowlink[parent], lowlink[v])
                if lowlink[v] == indices[v]:
                    component: list[str] = []
                    while True:
                        member = tarjan_stack.pop()
                        on_stack.remove(member)
                        component.append(member)
                        if member == v:
                            break
                    component.reverse()
                    if len(component) > 1 or (len(component) == 1 and component[0] in self_loops):
                        sccs.append(component)
    return sccs


def assert_acyclic_stages(edges: Sequence[StageEdge]) -> None:
    """Validate stage DAG using iterative Tarjan SCC and raise ERR_CYCLE_DETECTED on cycles."""
    cyclic_sccs = find_stage_sccs_iterative(edges)
    if cyclic_sccs:
        first_cycle = cyclic_sccs[0]
        cycle_path = first_cycle + [first_cycle[0]]
        raise CycleDependencyError(
            f"Cyclic stage dependency detected: {' -> '.join(cycle_path)}",
            cycle_path=cycle_path,
        )


class GenerationCoordinator:
    """Executes optimistic-locked switches, rollbacks, and cross-module config_hash invalidation."""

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
        self._cache = cache_registry
        self._grid_service = grid_service
        self._revoke_service = revoke_service
        self._berth_service = berth_service
        self._audit_service = audit_service
        self._base_config = dict(base_config or {})

    def _compute_generation_hash(self, gen_id: str, overrides: dict[str, Any], revoke_epoch: int) -> str:
        merged = dict(self._base_config)
        merged.update(overrides)
        merged["grid_policy"] = self._grid_service.policy_params
        merged["gen_id"] = gen_id
        merged["revoke_epoch"] = revoke_epoch
        return canonical_config_hash(merged)

    def _apply_policy_overrides(self, overrides: dict[str, Any]) -> None:
        if any(k in overrides for k in ("water_level_step_m", "draft_step_m", "min_water_level_m")):
            self._grid_service.update_grid_policy(
                water_level_step_m=overrides.get("water_level_step_m"),
                draft_step_m=overrides.get("draft_step_m"),
                min_water_level_m=overrides.get("min_water_level_m"),
            )
        if any(k in overrides for k in ("rrf_k", "weight_grid", "weight_hydro")):
            self._berth_service.update_fusion_params(
                rrf_k=overrides.get("rrf_k"),
                weight_grid=overrides.get("weight_grid"),
                weight_hydro=overrides.get("weight_hydro"),
            )

    @staticmethod
    def _chamber_slot_counts(slots: Sequence[NormalizedDeltaSlot]) -> dict[str, int]:
        counts: dict[str, int] = {}
        for s in slots:
            counts[s.canonical_id] = counts.get(s.canonical_id, 0) + 1
        return counts

    def switch_generation(
        self,
        request: GenerationCommitRequest,
        slots: Sequence[NormalizedDeltaSlot],
    ) -> GenerationSwitchResult:
        assert_acyclic_stages(request.stage_edges)
        self._apply_policy_overrides(request.policy_overrides)

        current_state = self._store.get_gen_state()
        from_gen_id = str(current_state.get("active_gen_id", "gen-0"))
        revoke_epoch = self._revoke_service.latest_revoke_epoch
        new_config_hash = self._compute_generation_hash(
            request.gen_id, request.policy_overrides, revoke_epoch
        )

        active_slots, revoked_ids = self._revoke_service.filter_non_resurrecting(
            slots,
            lambda s: (s.canonical_id, s.start_epoch, s.end_epoch, s.slot_id),
        )
        snapshot_payload = {
            "gen_id": request.gen_id,
            "policy_overrides": request.policy_overrides,
            "slots": [s.to_dict() for s in active_slots],
            "dropped_revoked_ids": revoked_ids,
        }
        updated_state = self._store.switch_generation_optimistic(
            expected_gen_version=request.expected_gen_version,
            new_gen_id=request.gen_id,
            config_hash=new_config_hash,
            parent_gen_id=from_gen_id,
            snapshot_payload=snapshot_payload,
        )

        self._grid_service.commit_epoch_segment(
            gen_id=request.gen_id,
            slots=active_slots,
            config_hash=new_config_hash,
        )
        invalidated = self._cache.propagate_generation_change(request.gen_id, new_config_hash)

        voucher = self._audit_service.record_voucher(
            action="gen_switch",
            from_gen_id=from_gen_id,
            to_gen_id=request.gen_id,
            gen_version=int(updated_state["active_gen_version"]),
            config_hash=new_config_hash,
            revoke_epoch=revoke_epoch,
            revoked_slot_ids=revoked_ids,
            chamber_slot_counts=self._chamber_slot_counts(active_slots),
        )
        return GenerationSwitchResult(
            active_gen_id=request.gen_id,
            active_gen_version=int(updated_state["active_gen_version"]),
            config_hash=new_config_hash,
            invalidated_caches=invalidated,
            voucher_id=voucher.voucher_id,
            active_slot_count=len(active_slots),
            dropped_revoked_count=len(revoked_ids),
        )

    def rollback_generation(self, request: RollbackRequest) -> RollbackResult:
        target_record = self._store.load_snapshot(request.target_gen_id)
        if target_record is None:
            raise ConfigConflictError(f"Unknown target generation snapshot: {request.target_gen_id}")

        current_state = self._store.get_gen_state()
        from_gen_id = str(current_state.get("active_gen_id", "gen-0"))
        snap = target_record["snapshot"]
        overrides = dict(snap.get("policy_overrides") or {})
        self._apply_policy_overrides(overrides)

        restored_slots = [
            NormalizedDeltaSlot(
                canonical_id=row["canonical_id"],
                raw_chamber_name=row["raw_chamber_name"],
                seq_no=int(row["seq_no"]),
                slot_id=row["slot_id"],
                start_epoch=int(row["start_epoch"]),
                end_epoch=int(row["end_epoch"]),
                water_level_m=float(row["water_level_m"]),
                max_draft_m=float(row["max_draft_m"]),
                queue_slack=float(row["queue_slack"]),
                exposure_pos=int(row["exposure_pos"]),
                hydro_vector=tuple(float(v) for v in row["hydro_vector"]),
            )
            for row in snap.get("slots", [])
        ]

        # Enforce monotonic tombstones so revoked drought closures NEVER resurrect on rollback
        surviving_slots, revoked_ids = self._revoke_service.filter_non_resurrecting(
            restored_slots,
            lambda s: (s.canonical_id, s.start_epoch, s.end_epoch, s.slot_id),
        )
        revoke_epoch = self._revoke_service.latest_revoke_epoch
        rollback_hash = self._compute_generation_hash(
            request.target_gen_id, overrides, revoke_epoch
        )
        rollback_snapshot = {
            "gen_id": request.target_gen_id,
            "policy_overrides": overrides,
            "slots": [s.to_dict() for s in surviving_slots],
            "dropped_revoked_ids": revoked_ids,
            "rollback_reason": request.reason,
        }
        updated_state = self._store.switch_generation_optimistic(
            expected_gen_version=request.expected_gen_version,
            new_gen_id=request.target_gen_id,
            config_hash=rollback_hash,
            parent_gen_id=from_gen_id,
            snapshot_payload=rollback_snapshot,
        )

        self._grid_service.commit_epoch_segment(
            gen_id=request.target_gen_id,
            slots=surviving_slots,
            config_hash=rollback_hash,
        )
        invalidated = self._cache.propagate_generation_change(request.target_gen_id, rollback_hash)

        voucher = self._audit_service.record_voucher(
            action="lowwater_rollback",
            from_gen_id=from_gen_id,
            to_gen_id=request.target_gen_id,
            gen_version=int(updated_state["active_gen_version"]),
            config_hash=rollback_hash,
            revoke_epoch=revoke_epoch,
            revoked_slot_ids=revoked_ids,
            chamber_slot_counts=self._chamber_slot_counts(surviving_slots),
        )
        return RollbackResult(
            rolled_back_to_gen_id=request.target_gen_id,
            from_gen_id=from_gen_id,
            active_gen_version=int(updated_state["active_gen_version"]),
            config_hash=rollback_hash,
            invalidated_caches=invalidated,
            revoked_preserved_count=len(revoked_ids),
            active_slot_count=len(surviving_slots),
            voucher=voucher.to_dict(),
        )
