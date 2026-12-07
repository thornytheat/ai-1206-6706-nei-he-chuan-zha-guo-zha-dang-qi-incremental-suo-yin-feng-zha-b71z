"""Public facade for stopped-measurement candidate retrieval with CI and borrow scope."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Any

from barge_lock_index.chamber_stream_in.alias_union_find import ChamberAliasUnionFind
from barge_lock_index.chamber_stream_in.contracts import AliasPair
from barge_lock_index.core.lock_wal_store import LockWalStore, intervals_overlap

from .borrow_scope import BorrowScopeDecision, BorrowScopeResolver, BorrowTopology
from .ci_estimator import (
    ConfidenceIntervalResult,
    ShallowRiskEstimate,
    WeightedSample,
    estimate_confidence_interval,
    estimate_shallow_risk,
)
from .contracts import (
    BorrowPolicy,
    ObservationIngestReport,
    ObservationRecord,
    StopMeasureQuery,
    StopMeasureWindow,
)
from .observation_store import ObservationLedger

TIER_RANK = {"direct": 0, "borrowed": 1, "none": 2}
TIER_LABELS = {
    "direct": "自有有效观测支撑",
    "borrowed": "仅可借用邻闸观测（保守折减）",
    "none": "无可用观测证据",
}


@dataclass
class StopMeasureCandidate:
    """One ranked stopped-measurement chamber candidate with CI and borrow decision."""

    rank: int
    canonical_id: str
    chamber_name: str
    stopped: bool
    support_tier: str
    evidence_mode: str
    schedule_action: str
    schedule_score: float
    stop_window: dict[str, Any] | None
    stop_window_ids: list[str]
    own_valid_count: int
    own_zero_fill_count: int
    own_revoked_count: int
    borrowed_valid_count: int
    borrowed_zero_fill_count: int
    borrowed_revoked_count: int
    revoked_observation_count: int
    used_donor_ids: list[str]
    ci: ConfidenceIntervalResult
    shallow_risk: ShallowRiskEstimate
    borrow_scope: BorrowScopeDecision
    reasons: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "rank": self.rank,
            "canonical_id": self.canonical_id,
            "chamber_name": self.chamber_name,
            "stopped": self.stopped,
            "support_tier": self.support_tier,
            "support_tier_label": TIER_LABELS.get(self.support_tier, self.support_tier),
            "evidence_mode": self.evidence_mode,
            "schedule_action": self.schedule_action,
            "schedule_score": round(self.schedule_score, 6),
            "stop_window": self.stop_window,
            "stop_window_ids": list(self.stop_window_ids),
            "own_valid_observation_count": self.own_valid_count,
            "own_zero_fill_count": self.own_zero_fill_count,
            "own_revoked_count": self.own_revoked_count,
            "borrowed_valid_observation_count": self.borrowed_valid_count,
            "borrowed_zero_fill_count": self.borrowed_zero_fill_count,
            "borrowed_revoked_count": self.borrowed_revoked_count,
            "revoked_observation_count": self.revoked_observation_count,
            "used_donor_ids": list(self.used_donor_ids),
            "confidence_interval": self.ci.to_dict(),
            "ci": self.ci.to_dict(),
            "shallow_risk": self.shallow_risk.to_dict(),
            "risk": self.shallow_risk.to_dict(),
            "borrow_scope": self.borrow_scope.to_dict(),
            "borrow_scope_decision": self.borrow_scope.to_dict(),
            "reasons": list(self.reasons),
        }


@dataclass
class StopMeasureCandidateResponse:
    """Envelope returned by :class:`StopMeasureCiService.query_candidates`."""

    status_code: str
    query: dict[str, Any]
    confidence_level: float
    drought_threshold_m: float
    ranking_policy: str
    data_version: int
    candidate_count: int
    zero_fill_excluded_count: int
    revoked_observation_filtered_count: int
    candidates: list[StopMeasureCandidate] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "query": dict(self.query),
            "confidence_level": self.confidence_level,
            "drought_threshold_m": self.drought_threshold_m,
            "ranking_policy": self.ranking_policy,
            "data_version": self.data_version,
            "candidate_count": self.candidate_count,
            "zero_fill_excluded_count": self.zero_fill_excluded_count,
            "revoked_observation_filtered_count": self.revoked_observation_filtered_count,
            "candidates": [c.to_dict() for c in self.candidates],
        }


class StopMeasureCiService:
    """Determines the borrowable observation range and ranks stopped chambers with CIs."""

    SUBSYSTEM_NAME = "stop_measure_ci"

    def __init__(
        self,
        store: LockWalStore | None = None,
        revoke_service: Any | None = None,
        cache_registry: Any | None = None,
        policy: dict[str, Any] | BorrowPolicy | None = None,
        topology: dict[str, Any] | BorrowTopology | None = None,
        seed_aliases: list[list[str] | tuple[str, str]] | None = None,
        canonical_pattern: str = r"^LOCK-\d{2}-[NSWE]$",
        drought_threshold_m: float | None = None,
    ) -> None:
        self._store = store
        self._revoke_service = revoke_service
        self._cache_registry = cache_registry
        if cache_registry is not None and hasattr(cache_registry, "register_subsystem"):
            cache_registry.register_subsystem(self.SUBSYSTEM_NAME)

        self._policy = policy if isinstance(policy, BorrowPolicy) else BorrowPolicy.from_dict(policy)
        self._threshold = (
            float(drought_threshold_m) if drought_threshold_m is not None else self._policy.drought_threshold_m
        )
        if topology is None:
            self._topology = BorrowTopology()
        elif isinstance(topology, BorrowTopology):
            self._topology = topology
        else:
            self._topology = BorrowTopology.from_dict(topology)
        self._resolver = BorrowScopeResolver(self._policy, self._topology)
        self._ledger = ObservationLedger(store=store)
        self._dsu = ChamberAliasUnionFind(canonical_pattern=canonical_pattern)
        for pair in seed_aliases or []:
            parsed = AliasPair.from_raw(pair)
            self._dsu.union(parsed.left_alias, parsed.right_alias)
        self._lock = threading.RLock()
        self._query_version = 0

    # ------------------------------------------------------------------ config
    @property
    def policy(self) -> BorrowPolicy:
        return self._policy

    @property
    def topology(self) -> BorrowTopology:
        return self._topology

    @property
    def ledger(self) -> ObservationLedger:
        return self._ledger

    def update_policy(self, raw_policy: dict[str, Any]) -> BorrowPolicy:
        self._policy = BorrowPolicy.from_dict(raw_policy)
        self._resolver = BorrowScopeResolver(self._policy, self._topology)
        if "drought_threshold_m" in (raw_policy or {}):
            self._threshold = float(raw_policy["drought_threshold_m"])
        with self._lock:
            self._query_version += 1
        return self._policy

    def set_topology(self, raw_topology: dict[str, Any] | BorrowTopology) -> BorrowTopology:
        self._topology = (
            raw_topology if isinstance(raw_topology, BorrowTopology) else BorrowTopology.from_dict(raw_topology)
        )
        self._resolver.update_topology(self._topology)
        with self._lock:
            self._query_version += 1
        return self._topology

    def resolve_chamber(self, chamber_name: str, extra_aliases: list[list[str] | tuple[str, str]] | None = None) -> str:
        for raw_pair in extra_aliases or []:
            pair = AliasPair.from_raw(raw_pair)
            self._dsu.union(pair.left_alias, pair.right_alias)
        return self._dsu.canonical_of(str(chamber_name).strip())

    def ledger_summary(self) -> dict[str, Any]:
        return self._ledger.summary()

    # ---------------------------------------------------------------- ingestion
    def ingest_batch(
        self,
        raw_payload: list[dict[str, Any]] | dict[str, Any],
        alias_pairs: list[list[str] | tuple[str, str]] | None = None,
    ) -> ObservationIngestReport:
        """Ingest observations (and optionally stop windows / topology) with revision handling."""
        if isinstance(raw_payload, list):
            records_raw: list[dict[str, Any]] = list(raw_payload)
            windows_raw: list[dict[str, Any]] = []
            topology_raw: dict[str, Any] | None = None
            payload_aliases = alias_pairs
        elif isinstance(raw_payload, dict):
            records_raw = list(raw_payload.get("observations") or raw_payload.get("records") or [])
            windows_raw = list(
                raw_payload.get("stop_windows")
                or raw_payload.get("stop_measure_windows")
                or raw_payload.get("stop")
                or []
            )
            topology_raw = raw_payload.get("topology")
            payload_aliases = alias_pairs if alias_pairs is not None else raw_payload.get("alias_pairs", [])
        else:
            raise TypeError("Observation payload must be a list or JSON object")

        if payload_aliases:
            for raw_pair in payload_aliases:
                pair = AliasPair.from_raw(raw_pair)
                self._dsu.union(pair.left_alias, pair.right_alias)
        if topology_raw is not None:
            self.set_topology(topology_raw)

        report = ObservationIngestReport(total_input=len(records_raw))
        report.topology_loaded = topology_raw is not None

        for wraw in windows_raw:
            label = str(wraw.get("chamber_name", wraw.get("canonical_id", ""))).strip()
            canonical = self.resolve_chamber(label) if label else str(wraw.get("canonical_id", "")).strip()
            window = StopMeasureWindow.from_dict(wraw, canonical_id=canonical)
            if self._ledger.add_stop_window(window):
                report.stop_window_count += 1

        for rraw in records_raw:
            label = str(rraw.get("chamber_name", rraw.get("canonical_id", ""))).strip()
            canonical = self.resolve_chamber(label) if label else str(rraw.get("canonical_id", "")).strip()
            record = ObservationRecord.from_dict(rraw, canonical_id=canonical)
            report.accepted_records += 1
            is_valid = record.is_valid_observation(self._policy.zero_fields, self._policy.forced_invalid_statuses)
            if is_valid:
                report.valid_observation_count += 1
            else:
                report.zero_fill_invalid_count += 1

            _, outcome = self._ledger.ingest(record)
            if outcome == "inserted":
                report.inserted_period_keys.append(record.period_key)
            elif outcome == "revised":
                report.revised_period_keys.append(record.period_key)
            elif outcome == "stale_rejected":
                report.stale_revision_count += 1

        report.canonical_alias_map = dict(self._dsu.export_mapping())
        with self._lock:
            self._query_version += 1
        return report

    # ------------------------------------------------------------------ query
    def search(
        self,
        raw_query: dict[str, Any] | StopMeasureQuery,
        gen_id: str | None = None,
        config_hash: str | None = None,
    ) -> StopMeasureCandidateResponse:
        """Interface-compatible search entry point (generation args accepted for symmetry)."""
        return self.query_candidates(raw_query)

    def query_candidates(self, raw_query: dict[str, Any] | StopMeasureQuery) -> StopMeasureCandidateResponse:
        query = raw_query if isinstance(raw_query, StopMeasureQuery) else StopMeasureQuery.from_dict(raw_query)
        level = query.confidence_level or self._policy.confidence_level

        target_ids = self._resolve_targets(query)
        candidates: list[StopMeasureCandidate] = []
        total_zero_excluded = 0
        total_revoked_filtered = 0
        for canonical_id in target_ids:
            candidate, zero_count, revoked_count = self._evaluate(canonical_id, query, level)
            candidates.append(candidate)
            total_zero_excluded += zero_count
            total_revoked_filtered += revoked_count

        candidates.sort(key=lambda c: self._sort_key(c))
        for index, candidate in enumerate(candidates, start=1):
            candidate.rank = index
        ranked = candidates[: query.top_k]

        status = "OK" if target_ids else "EMPTY_STOP_MEASURE_POOL"
        return StopMeasureCandidateResponse(
            status_code=status,
            query={
                "start_utc": query.start_utc,
                "end_utc": query.end_utc,
                "start_epoch": query.start_epoch,
                "end_epoch": query.end_epoch,
                "vessel_draft_m": query.vessel_draft_m,
                "confidence_level_requested": query.confidence_level,
                "top_k": query.top_k,
                "candidate_scope": query.candidate_scope,
                "chamber_names": list(query.chamber_names),
            },
            confidence_level=level,
            drought_threshold_m=self._threshold,
            ranking_policy=self._policy.ranking_mode,
            data_version=self._ledger.data_version + self._query_version,
            candidate_count=len(ranked),
            zero_fill_excluded_count=total_zero_excluded,
            revoked_observation_filtered_count=total_revoked_filtered,
            candidates=ranked,
        )

    @staticmethod
    def _sort_key(candidate: StopMeasureCandidate) -> tuple[int, float, str]:
        bound = candidate.ci.conservative_bound_m
        safety = bound if bound is not None else float("-inf")
        return (TIER_RANK[candidate.support_tier], -safety, candidate.canonical_id)

    def _resolve_targets(self, query: StopMeasureQuery) -> list[str]:
        if query.chamber_names:
            resolved: list[str] = []
            for name in query.chamber_names:
                cid = self.resolve_chamber(name)
                if cid not in resolved:
                    resolved.append(cid)
            return sorted(resolved)

        stop_ids = sorted(
            {
                w.canonical_id
                for w in self._ledger.all_stop_windows()
                if intervals_overlap(w.start_epoch, w.end_epoch, query.start_epoch, query.end_epoch)
            }
        )
        if query.candidate_scope == "all" or query.include_all_chambers:
            known = set(stop_ids)
            known.update(self._topology.chamber_ids())
            known.update(r.canonical_id for r in self._ledger.all_current_records())
            return sorted(known)
        return stop_ids

    def _revoke_check(self, canonical_id: str, start_epoch: int, end_epoch: int, slot_id: str = "") -> bool:
        if self._revoke_service is None:
            return False
        result = self._revoke_service.check_slot(canonical_id, start_epoch, end_epoch, slot_id)
        return bool(result.revoked)

    def _evaluate(
        self,
        canonical_id: str,
        query: StopMeasureQuery,
        confidence_level: float,
    ) -> tuple[StopMeasureCandidate, int, int]:
        policy = self._policy
        qs, qe = query.start_epoch, query.end_epoch

        windows = [
            w for w in self._ledger.stop_windows(canonical_id)
            if intervals_overlap(w.start_epoch, w.end_epoch, qs, qe)
        ]
        stopped = bool(windows)
        matched_window = sorted(windows, key=lambda w: (w.start_epoch, w.window_id))[0] if windows else None

        # ---- own observations in the query period ---------------------------------
        own_valid: list[ObservationRecord] = []
        own_zero = 0
        own_revoked = 0
        for record in self._ledger.records_for_chamber(canonical_id):
            if not intervals_overlap(record.start_epoch, record.end_epoch, qs, qe):
                continue
            if self._revoke_check(canonical_id, record.start_epoch, record.end_epoch, record.slot_id):
                own_revoked += 1
                continue
            if not record.is_valid_observation(policy.zero_fields, policy.forced_invalid_statuses):
                own_zero += 1
                continue
            own_valid.append(record)

        # ---- borrow scope decision (the auditable range) --------------------------
        scope = self._resolver.decide(canonical_id)

        # ---- borrowed observations from in-scope donors ---------------------------
        borrowed_pairs: list[tuple[float, ObservationRecord, str]] = []
        used_donors: list[str] = []
        borrowed_zero = 0
        borrowed_revoked = 0
        for donor_id in scope.eligible_donor_ids:
            decision = scope.decision_for(donor_id)
            affinity_weight = decision.weight if decision is not None else 0.0
            donor_records = [
                r for r in self._ledger.records_for_chamber(donor_id)
                if intervals_overlap(r.start_epoch, r.end_epoch, qs, qe)
            ]
            donor_records.sort(key=lambda r: (r.start_epoch, r.record_id))
            for record in donor_records:
                if self._revoke_check(donor_id, record.start_epoch, record.end_epoch, record.slot_id):
                    borrowed_revoked += 1
                    continue
                if not record.is_valid_observation(policy.zero_fields, policy.forced_invalid_statuses):
                    borrowed_zero += 1
                    continue
                borrowed_pairs.append((affinity_weight, record, donor_id))
                if donor_id not in used_donors:
                    used_donors.append(donor_id)

        # Cap borrowed evidence while keeping the highest-affinity donors first.
        borrowed_pairs.sort(key=lambda item: (-item[0], item[1].start_epoch, item[2]))
        borrowed_pairs = borrowed_pairs[: policy.max_borrowed_observations]
        borrowed_samples = [
            WeightedSample(
                value_m=record.water_level_m,
                weight=weight,
                source_kind="borrowed",
                source_id=donor_id,
            )
            for weight, record, donor_id in borrowed_pairs
        ]
        borrowed_valid = len(borrowed_samples)

        # ---- CI / risk / tier -----------------------------------------------------
        if own_valid:
            tier = "direct"
            evidence_mode = "direct_own_observations"
            samples = [
                WeightedSample(value_m=r.water_level_m, weight=1.0, source_kind="direct", source_id=canonical_id)
                for r in own_valid
            ]
            ci = estimate_confidence_interval(
                samples,
                confidence_level=confidence_level,
                z_values=policy.z_values,
                borrow_variance_inflation=policy.variance_inflation,
                borrow_conservative_offset_m=policy.conservative_offset_m,
            )
        elif borrowed_samples:
            tier = "borrowed"
            evidence_mode = "scoped_neighbor_borrow_conservative"
            ci = estimate_confidence_interval(
                borrowed_samples,
                confidence_level=confidence_level,
                z_values=policy.z_values,
                borrow_variance_inflation=policy.variance_inflation,
                borrow_conservative_offset_m=policy.conservative_offset_m,
            )
        else:
            tier = "none"
            evidence_mode = "no_usable_evidence"
            ci = estimate_confidence_interval(
                [],
                confidence_level=confidence_level,
                z_values=policy.z_values,
            )

        risk = estimate_shallow_risk(ci, self._threshold)
        action, reasons = self._decide_action(
            tier=tier,
            ci=ci,
            risk=risk,
            scope=scope,
            own_zero=own_zero,
            own_revoked=own_revoked,
            borrowed_zero=borrowed_zero,
            borrowed_revoked=borrowed_revoked,
            used_donors=used_donors,
        )
        score = self._schedule_score(tier, ci, risk, len(own_valid))

        profile = self._topology.profiles.get(canonical_id)
        chamber_name = (
            self._ledger.display_name(canonical_id)
            or (profile.name if profile is not None and profile.name else canonical_id)
        )
        candidate = StopMeasureCandidate(
            rank=0,
            canonical_id=canonical_id,
            chamber_name=chamber_name,
            stopped=stopped,
            support_tier=tier,
            evidence_mode=evidence_mode,
            schedule_action=action,
            schedule_score=score,
            stop_window=matched_window.to_dict() if matched_window is not None else None,
            stop_window_ids=[w.window_id for w in windows],
            own_valid_count=len(own_valid),
            own_zero_fill_count=own_zero,
            own_revoked_count=own_revoked,
            borrowed_valid_count=borrowed_valid,
            borrowed_zero_fill_count=borrowed_zero,
            borrowed_revoked_count=borrowed_revoked,
            revoked_observation_count=own_revoked + borrowed_revoked,
            used_donor_ids=used_donors,
            ci=ci,
            shallow_risk=risk,
            borrow_scope=scope,
            reasons=reasons,
        )
        zero_total = own_zero + borrowed_zero
        revoked_total = own_revoked + borrowed_revoked
        return candidate, zero_total, revoked_total

    def _schedule_score(
        self,
        tier: str,
        ci: ConfidenceIntervalResult,
        risk: ShallowRiskEstimate,
        own_valid_count: int,
    ) -> float:
        score = float(self._policy.tier_bonus.get(tier, 0.0))
        if ci.conservative_bound_m is not None:
            safety_gap = max(-5.0, min(5.0, ci.conservative_bound_m - self._threshold))
            score += safety_gap * self._policy.safety_scale
        score += min(own_valid_count, 5) * 1.0
        if risk.probability is not None:
            score -= self._policy.risk_penalty_scale * risk.probability
        return score

    def _decide_action(
        self,
        tier: str,
        ci: ConfidenceIntervalResult,
        risk: ShallowRiskEstimate,
        scope: BorrowScopeDecision,
        own_zero: int,
        own_revoked: int,
        borrowed_zero: int,
        borrowed_revoked: int,
        used_donors: list[str],
    ) -> tuple[str, list[str]]:
        reasons: list[str] = []
        if own_zero:
            reasons.append(f"停测时段 {own_zero} 条全零填充记录已判为无效观测，未计入置信区间")
        if borrowed_zero:
            reasons.append(f"邻闸 {borrowed_zero} 条全零填充记录同样不计入有效观测")
        if own_revoked:
            reasons.append(f"本闸 {own_revoked} 条观测落入封闸撤单墓碑窗口，已永久排除（回滚不复活）")
        if borrowed_revoked:
            reasons.append(f"借用邻闸 {borrowed_revoked} 条观测被封闸撤单墓碑拦截，不参与打分")
        if scope.eligible_donor_ids:
            reasons.append(
                "可借观测范围：" + "、".join(scope.eligible_donor_ids)
                + f"（半径 {scope.max_radius_km:g}km，同航段={scope.same_segment_only}）"
            )
        excluded = [d for d in scope.decisions if not d.eligible and d.exclusion_reasons]
        for d in excluded[:4]:
            reasons.append(f"邻闸 {d.donor_canonical_id} 不在借用范围：{'; '.join(d.exclusion_reasons)}")

        guard = self._policy.threshold_guard_m
        threshold = self._threshold
        if tier == "none":
            action = "HOLD_NO_USABLE_OBSERVATION"
            reasons.append("查询时段内无自有有效观测，且借用范围内无未被墓碑拦截的有效邻闸观测，建议暂缓排档并安排补测")
            return action, reasons

        if tier == "direct":
            assert ci.high_m is not None and ci.low_m is not None
            if risk.band == "HIGH" or ci.high_m < threshold:
                action = "KEEP_SLOT_WITH_SHALLOW_RISK"
                reasons.append(
                    f"自有补测观测支撑该档期（优先保档），但置信区间上界 {ci.high_m:.2f}m "
                    f"低于警戒线 {threshold:.2f}m，须按浅水风险管控"
                )
            elif ci.low_m < threshold + guard:
                action = "KEEP_DIRECT_OBSERVATION_CAUTION"
                reasons.append(f"自有观测支撑档期，置信区间下界 {ci.low_m:.2f}m 接近警戒线，建议保留并复核")
            else:
                action = "SCHEDULE_WITH_DIRECT_OBSERVATION"
                reasons.append(f"自有有效观测置信区间 [{ci.low_m:.2f}, {ci.high_m:.2f}]m 整体高于警戒线")
            return action, reasons

        # borrowed
        bound = ci.conservative_bound_m or float("-inf")
        if bound >= threshold + guard and risk.band != "HIGH":
            action = "SCHEDULE_WITH_SCOPED_BORROW"
            reasons.append(
                f"仅能借用 {len(used_donors)} 个范围内邻闸观测；经亲和度折减、方差膨胀与保守下移后 "
                f"规划下界 {bound:.2f}m 仍高于警戒线 {threshold:.2f}m"
            )
        elif bound >= threshold:
            action = "BORROWED_CAUTION_CONSERVATIVE_BOUND"
            reasons.append(
                f"借用证据的保守规划下界 {bound:.2f}m 仅勉强高于警戒线 {threshold:.2f}m，"
                "邻闸偏深可能低估浅水风险，建议降权排档并催促本闸补测"
            )
        else:
            action = "HOLD_BORROWED_EVIDENCE_INSUFFICIENT"
            reasons.append(
                f"借用邻闸观测经保守调整后规划下界 {bound:.2f}m 低于警戒线 {threshold:.2f}m，"
                "不得按邻闸深水位放行，暂缓排档"
            )
        return action, reasons


# Descriptive aliases for callers that name the capability after its headline output.
StopMeasureService = StopMeasureCiService
StopMeasureCandidateService = StopMeasureCiService
StopMeasureRankingService = StopMeasureCiService
ObservationBorrowService = StopMeasureCiService
StopMeasureCandidateFinder = StopMeasureCiService
