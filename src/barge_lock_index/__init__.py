"""Top-level orchestration facade for barge_lock_index."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from barge_lock_index.chamber_stream_in import ChamberStreamService, NormalizedDeltaSlot
from barge_lock_index.core import ConfigCacheRegistry, LockWalStore
from barge_lock_index.draft_grid_seg import DraftGridSegmentService
from barge_lock_index.lock_audit_book import LockAuditBookService
from barge_lock_index.lock_berth_find import LockBerthFindService
from barge_lock_index.lock_gen_switch import LockGenSwitchService
from barge_lock_index.lowwater_revoke import LowWaterRevokeService
from barge_lock_index.stop_measure_ci import StopMeasureCiService
from barge_lock_index.transit_score_cal import TransitScoreCalService

__version__ = "0.1.0"


def default_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_json_config(config_dir: Path, filename: str) -> dict[str, Any]:
    target = config_dir / filename
    if target.is_file():
        return json.loads(target.read_text(encoding="utf-8"))
    return {}


class BargeLockPipeline:
    """Orchestrates chamber ingestion, draft-grid indexing, revocations, search, and rollbacks."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_dir: str | Path | None = None,
    ) -> None:
        root = default_project_root()
        resolved_cfg_dir = Path(config_dir or os.environ.get("BLI_CONFIG_DIR") or (root / "configs"))
        resolved_db = Path(db_path or os.environ.get("BLI_DB_PATH") or (root / "data" / "barge_lock_index.sqlite3"))

        self.grid_policy = load_json_config(resolved_cfg_dir, "draft_grid_policy.json")
        self.ranking_rules = load_json_config(resolved_cfg_dir, "lock_ranking_rules.json")
        self.borrow_policy = load_json_config(resolved_cfg_dir, "observation_borrow_policy.json")
        self.waterway_topology = load_json_config(resolved_cfg_dir, "waterway_topology.json")

        self.store = LockWalStore(resolved_db)
        initial_state = self.store.get_gen_state()
        self.cache_registry = ConfigCacheRegistry(
            initial_config_hash=str(initial_state.get("config_hash", "bootstrap")),
            initial_gen_id=str(initial_state.get("active_gen_id", "gen-0")),
        )

        self.stream_service = ChamberStreamService(
            store=self.store,
            seed_aliases=self.grid_policy.get("seed_alias_pairs", []),
            canonical_pattern=str(self.grid_policy.get("canonical_code_pattern", r"^LOCK-\d{2}-[NSWE]$")),
        )
        self.revoke_service = LowWaterRevokeService(store=self.store)
        self.stop_measure_service = StopMeasureCiService(
            store=self.store,
            revoke_service=self.revoke_service,
            cache_registry=self.cache_registry,
            policy=self.borrow_policy or None,
            topology=self.waterway_topology or None,
            seed_aliases=self.grid_policy.get("seed_alias_pairs", []),
            canonical_pattern=str(self.grid_policy.get("canonical_code_pattern", r"^LOCK-\d{2}-[NSWE]$")),
            drought_threshold_m=float(self.grid_policy.get("drought_threshold_m", "2.80")),
        )
        # Alternate facade attribute names for callers naming the capability differently.
        self.stop_measure_ci_service = self.stop_measure_service
        self.observation_service = self.stop_measure_service
        self.grid_service = DraftGridSegmentService(
            cache_registry=self.cache_registry,
            revoke_service=self.revoke_service,
            water_level_step_m=str(self.grid_policy.get("water_level_step_m", "0.50")),
            draft_step_m=str(self.grid_policy.get("draft_step_m", "0.25")),
            min_water_level_m=str(self.grid_policy.get("min_water_level_m", "1.50")),
        )
        path_weights = self.ranking_rules.get("path_weights", {})
        self.berth_service = LockBerthFindService(
            grid_service=self.grid_service,
            revoke_service=self.revoke_service,
            cache_registry=self.cache_registry,
            rrf_k=int(self.ranking_rules.get("rrf_k", 60)),
            weight_grid=float(path_weights.get("draft_grid", 1.0)),
            weight_hydro=float(path_weights.get("hydro_vector", 1.0)),
        )
        score_w = self.ranking_rules.get("scoring_weights", {})
        raw_prop = self.ranking_rules.get("position_propensities", {})
        prop_map = {int(k): float(v) for k, v in raw_prop.items()} if raw_prop else None
        self.scorer_service = TransitScoreCalService(
            welford_eps=float(self.ranking_rules.get("welford_eps", 1e-12)),
            ips_propensity_floor=float(self.ranking_rules.get("ips_propensity_floor", 0.15)),
            scoring_weights=(
                float(score_w.get("draft_margin_z", 0.42)),
                float(score_w.get("queue_slack_z", 0.26)),
                float(score_w.get("hydro_cosine_z", 0.20)),
                float(score_w.get("ips_uplift_z", 0.12)),
            ),
            propensity_map=prop_map,
        )
        self.audit_service = LockAuditBookService(
            store=self.store,
            cache_registry=self.cache_registry,
            quota_quantum=str(self.ranking_rules.get("quota_decimal_quantum", "0.0001")),
        )
        self.gen_service = LockGenSwitchService(
            store=self.store,
            cache_registry=self.cache_registry,
            grid_service=self.grid_service,
            revoke_service=self.revoke_service,
            berth_service=self.berth_service,
            audit_service=self.audit_service,
            base_config={"grid_policy": self.grid_policy, "ranking_rules": self.ranking_rules},
        )
        self._pending_slots: list[NormalizedDeltaSlot] = []

    def ingest_deltas(
        self,
        deltas: list[dict[str, Any]],
        alias_pairs: list[list[str] | tuple[str, str]] | None = None,
        auto_commit_segment: bool = True,
    ) -> dict[str, Any]:
        report = self.stream_service.ingest_batch(deltas, alias_pairs)
        self._pending_slots = list(report.accepted_slots)
        state = self.gen_service.current_state()
        if auto_commit_segment:
            seg = self.grid_service.commit_epoch_segment(
                gen_id=str(state["active_gen_id"]),
                slots=self._pending_slots,
                config_hash=str(state["config_hash"]),
            )
            self.cache_registry.propagate_generation_change(
                str(state["active_gen_id"]), str(state["config_hash"])
            )
            segment_info = {
                "gen_id": seg.gen_id,
                "segment_digest": seg.segment_digest,
                "bucket_count": len(seg.postings_by_bucket),
                "dropped_revoked_count": seg.dropped_revoked_count,
            }
        else:
            segment_info = None
        out = report.to_dict()
        out["segment"] = segment_info
        return out

    def revoke_lowwater(
        self,
        notice: dict[str, Any],
        extra_aliases: list[list[str] | tuple[str, str]] | None = None,
    ) -> dict[str, Any]:
        canonical = self.stream_service.resolve_canonical_chamber(
            str(notice.get("chamber_name", "")), extra_aliases=extra_aliases
        )
        tombstone = self.revoke_service.revoke_closure(notice, canonical_chamber_id=canonical)
        state = self.gen_service.current_state()
        if self._pending_slots:
            self.grid_service.commit_epoch_segment(
                gen_id=str(state["active_gen_id"]),
                slots=self._pending_slots,
                config_hash=str(state["config_hash"]),
            )
        return tombstone.to_dict()

    def switch_generation(self, raw_request: dict[str, Any]) -> dict[str, Any]:
        res = self.gen_service.switch_generation(raw_request, self._pending_slots)
        return res.to_dict()

    def rollback_generation(self, raw_request: dict[str, Any]) -> dict[str, Any]:
        res = self.gen_service.rollback_generation(raw_request)
        return res.to_dict()

    def search_berths(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        state = self.gen_service.current_state()
        resp = self.berth_service.search(
            raw_query,
            gen_id=str(state["active_gen_id"]),
            config_hash=str(state["config_hash"]),
        )
        vessel_draft = float(raw_query.get("vessel_draft_m", 0.0))
        cal_report = self.scorer_service.score_candidates(resp.hits, vessel_draft_m=vessel_draft)
        out = resp.to_dict()
        out["calibrated_ranking"] = cal_report.to_dict()
        stop_measure = self.query_stop_measure_candidates(
            {
                "start_utc": raw_query.get("start_utc"),
                "end_utc": raw_query.get("end_utc"),
                "vessel_draft_m": vessel_draft,
                "water_level_m": raw_query.get("water_level_m"),
                "top_k": int(raw_query.get("stop_measure_top_k", 10)),
                "confidence_level": raw_query.get("stop_measure_confidence_level"),
                "candidate_scope": raw_query.get("stop_measure_scope", "stopped"),
            }
        )
        out["stop_measure_candidates"] = stop_measure
        # Alias envelopes for callers that refer to the capability by its output.
        out["confidence_interval_candidates"] = stop_measure
        out["stop_measure"] = stop_measure
        return out

    def ingest_observations(self, payload: dict[str, Any] | list[dict[str, Any]]) -> dict[str, Any]:
        """Ingest water-level observations, stop windows, and optional topology.

        Late supplements that reuse an existing ``(canonical_id, period)`` revise
        the current period state; zero-fill records are counted but never scored.
        """
        alias_pairs = payload.get("alias_pairs") if isinstance(payload, dict) else None
        report = self.stop_measure_service.ingest_batch(payload, alias_pairs=alias_pairs)
        return report.to_dict()

    def query_stop_measure_candidates(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        """Return the ranked stopped-measurement chamber list with confidence intervals."""
        return self.stop_measure_service.query_candidates(raw_query).to_dict()

    # Descriptive aliases for callers that name the capability after borrowing/CIs.
    def search_stop_measure(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        return self.query_stop_measure_candidates(raw_query)

    def stop_measure_candidates(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        return self.query_stop_measure_candidates(raw_query)

    def search_stop_measure_candidates(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        return self.query_stop_measure_candidates(raw_query)

    def get_stop_measure_candidates(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        return self.query_stop_measure_candidates(raw_query)

    def ingest_observation(self, payload: dict[str, Any] | list[dict[str, Any]]) -> dict[str, Any]:
        return self.ingest_observations(payload)

    def add_observations(self, payload: dict[str, Any] | list[dict[str, Any]]) -> dict[str, Any]:
        return self.ingest_observations(payload)

    def get_audit_book(self, export_path: str | Path | None = None) -> dict[str, Any]:
        state = self.gen_service.current_state()
        book = self.audit_service.get_book(
            gen_id=str(state["active_gen_id"]),
            gen_version=int(state["active_gen_version"]),
            config_hash=str(state["config_hash"]),
            export_path=export_path,
        )
        out = book.to_dict()
        out["cache_stats"] = self.cache_registry.stats()
        out["tombstones"] = self.revoke_service.snapshot().to_dict()
        return out

    def health_status(self) -> dict[str, Any]:
        state = self.gen_service.current_state()
        return {
            "status": "ok",
            "service": "barge_lock_index",
            "version": __version__,
            "active_gen_id": state.get("active_gen_id"),
            "active_gen_version": state.get("active_gen_version"),
            "config_hash": state.get("config_hash"),
            "revoke_epoch": state.get("revoke_epoch"),
        }
