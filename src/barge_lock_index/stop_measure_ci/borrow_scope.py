"""Waterway topology graph and explicit neighbour-observation borrow scope decisions.

The resolver does NOT look at observation values. It decides, for a target
stopped-measurement chamber, the *range* of chambers whose observations are
eligible to be borrowed: same navigable segment first, shortest graph distance
within ``max_radius_km``, comparable sill elevation, and sufficient hydraulic
profile similarity. Every excluded neighbour carries machine-readable reasons so
the dispatch response can justify the borrowing boundary.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Iterable

from .contracts import BorrowPolicy, ChamberProfile


def _safe_cosine(vec_a: Iterable[float], vec_b: Iterable[float]) -> float | None:
    """Cosine similarity with near-zero norm guard; None when vectors are unavailable."""
    a = [float(x) for x in vec_a]
    b = [float(x) for x in vec_b]
    if len(a) != 8 or len(b) != 8 or not a:
        return None
    norm_a = math.sqrt(sum(x * x for x in a))
    norm_b = math.sqrt(sum(x * x for x in b))
    if norm_a <= 1e-12 or norm_b <= 1e-12:
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    return max(-1.0, min(1.0, dot / (norm_a * norm_b)))


@dataclass(frozen=True)
class BorrowDonorDecision:
    """Scope verdict for one candidate donor chamber."""

    donor_canonical_id: str
    eligible: bool
    same_segment: bool
    segment_id: str | None
    distance_km: float | None
    sill_diff_m: float | None
    hydro_cosine: float | None
    distance_score: float
    sill_score: float
    hydro_score: float
    affinity: float
    weight: float
    exclusion_reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "donor_canonical_id": self.donor_canonical_id,
            "eligible": self.eligible,
            "same_segment": self.same_segment,
            "segment_id": self.segment_id,
            "distance_km": None if self.distance_km is None else round(self.distance_km, 6),
            "sill_diff_m": None if self.sill_diff_m is None else round(self.sill_diff_m, 6),
            "hydro_cosine": None if self.hydro_cosine is None else round(self.hydro_cosine, 6),
            "distance_score": round(self.distance_score, 9),
            "sill_score": round(self.sill_score, 9),
            "hydro_score": round(self.hydro_score, 9),
            "affinity": round(self.affinity, 9),
            "borrow_weight": round(self.weight, 9),
            "exclusion_reasons": list(self.exclusion_reasons),
        }


@dataclass(frozen=True)
class BorrowScopeDecision:
    """The complete borrowable range for one target chamber."""

    target_canonical_id: str
    borrow_enabled: bool
    max_radius_km: float
    same_segment_only: bool
    eligible_donor_ids: tuple[str, ...]
    decisions: tuple[BorrowDonorDecision, ...]

    def decision_for(self, donor_id: str) -> BorrowDonorDecision | None:
        for item in self.decisions:
            if item.donor_canonical_id == donor_id:
                return item
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "target_canonical_id": self.target_canonical_id,
            "borrow_enabled": self.borrow_enabled,
            "max_radius_km": self.max_radius_km,
            "same_segment_only": self.same_segment_only,
            "eligible_donor_ids": list(self.eligible_donor_ids),
            "donors": [d.to_dict() for d in self.decisions],
        }


class BorrowTopology:
    """Undirected weighted waterway graph with segment membership and chamber profiles."""

    def __init__(
        self,
        segments: dict[str, tuple[str, ...]] | None = None,
        links: dict[tuple[str, str], float] | None = None,
        profiles: dict[str, ChamberProfile] | None = None,
        segment_names: dict[str, str] | None = None,
    ) -> None:
        self.segments: dict[str, tuple[str, ...]] = dict(segments or {})
        self.segment_names: dict[str, str] = dict(segment_names or {})
        self._links: dict[tuple[str, str], float] = {}
        for (a, b), dist in (links or {}).items():
            self._links[tuple(sorted((a, b)))] = float(dist)
        self.profiles: dict[str, ChamberProfile] = dict(profiles or {})
        self._adj: dict[str, dict[str, float]] = {}
        for (a, b), dist in self._links.items():
            self._adj.setdefault(a, {})[b] = dist
            self._adj.setdefault(b, {})[a] = dist

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "BorrowTopology":
        raw = raw or {}
        segments: dict[str, tuple[str, ...]] = {}
        segment_names: dict[str, str] = {}
        for seg in raw.get("segments", []) or []:
            sid = str(seg.get("segment_id", seg.get("id", ""))).strip()
            chambers = tuple(str(c).strip() for c in seg.get("chambers", []) if str(c).strip())
            if not sid:
                sid = f"SEG-{len(segments) + 1}"
            segments[sid] = chambers
            if seg.get("name"):
                segment_names[sid] = str(seg["name"])
        links: dict[tuple[str, str], float] = {}
        for link in raw.get("links", []) or []:
            a = str(link.get("from", link.get("a", ""))).strip()
            b = str(link.get("to", link.get("b", ""))).strip()
            if not a or not b or a == b:
                continue
            links[(a, b)] = float(link.get("distance_km", link.get("distance", 1.0)))
        profiles = {
            cid: ChamberProfile.from_dict(cid, prof)
            for cid, prof in (raw.get("chamber_profiles", {}) or {}).items()
        }
        return cls(segments=segments, links=links, profiles=profiles, segment_names=segment_names)

    def chamber_ids(self) -> list[str]:
        ids: set[str] = set(self.profiles)
        for chambers in self.segments.values():
            ids.update(chambers)
        for a, b in self._links:
            ids.add(a)
            ids.add(b)
        return sorted(ids)

    def segment_id_of(self, chamber_id: str) -> str | None:
        for sid, chambers in self.segments.items():
            if chamber_id in chambers:
                return sid
        return None

    def shared_segment(self, a: str, b: str) -> str | None:
        sa = self.segment_id_of(a)
        sb = self.segment_id_of(b)
        if sa is not None and sa == sb:
            return sa
        return None

    def shortest_distance_km(self, source: str, target: str) -> float | None:
        """Dijkstra over the undirected link graph; None when disconnected."""
        if source == target:
            return 0.0
        if source not in self._adj or target not in self._adj:
            return None
        inf = math.inf
        dist: dict[str, float] = {source: 0.0}
        settled: set[str] = set()
        while True:
            current: str | None = None
            best = inf
            for node, d in dist.items():
                if node not in settled and d < best:
                    best = d
                    current = node
            if current is None:
                return None
            if current == target:
                return dist[target]
            settled.add(current)
            for nxt, edge_dist in self._adj.get(current, {}).items():
                if nxt in settled:
                    continue
                candidate = dist[current] + edge_dist
                if candidate < dist.get(nxt, inf):
                    dist[nxt] = candidate

    def hydro_cosine(self, a: str, b: str) -> float | None:
        pa = self.profiles.get(a)
        pb = self.profiles.get(b)
        if pa is None or pb is None or len(pa.hydro_profile) != 8 or len(pb.hydro_profile) != 8:
            return None
        return _safe_cosine(pa.hydro_profile, pb.hydro_profile)

    def with_extra_chamber(self, canonical_id: str, profile: ChamberProfile | None = None) -> "BorrowTopology":
        profiles = dict(self.profiles)
        if profile is not None:
            profiles[canonical_id] = profile
        elif canonical_id not in profiles:
            profiles[canonical_id] = ChamberProfile(canonical_id=canonical_id)
        return BorrowTopology(
            segments=self.segments,
            links=self._links,
            profiles=profiles,
            segment_names=self.segment_names,
        )


class BorrowScopeResolver:
    """Pure scope decision engine combining topology, hydraulic comparability, and policy."""

    def __init__(self, policy: BorrowPolicy, topology: BorrowTopology) -> None:
        self._policy = policy
        self._topology = topology

    @property
    def topology(self) -> BorrowTopology:
        return self._topology

    def update_topology(self, topology: BorrowTopology) -> None:
        self._topology = topology

    def _score_components(
        self,
        target_id: str,
        donor_id: str,
        distance: float | None,
        sill_diff: float | None,
        hydro_cos: float | None,
    ) -> tuple[float, float, float, float]:
        if distance is None:
            distance_score = 0.0
        else:
            distance_score = math.exp(-max(0.0, distance) / max(1e-9, self._policy.distance_decay_km))
        if sill_diff is None or self._policy.max_sill_diff_m <= 0:
            sill_score = 1.0 if sill_diff is None else 0.0
        else:
            sill_score = max(0.0, min(1.0, 1.0 - sill_diff / self._policy.max_sill_diff_m))
        hydro_score = 0.5 if hydro_cos is None else max(0.0, min(1.0, (hydro_cos + 1.0) / 2.0))
        affinity = (
            self._policy.w_distance * distance_score
            + self._policy.w_sill * sill_score
            + self._policy.w_hydro * hydro_score
        )
        affinity = max(0.0, min(1.0, affinity))
        return distance_score, sill_score, hydro_score, affinity

    def decide(self, target_canonical_id: str) -> BorrowScopeDecision:
        """Evaluate every other known chamber as a potential observation donor."""
        policy = self._policy
        decisions: list[BorrowDonorDecision] = []
        target_segment = self._topology.segment_id_of(target_canonical_id)

        for donor_id in self._topology.chamber_ids():
            if donor_id == target_canonical_id:
                continue
            reasons: list[str] = []
            shared_segment = self._topology.shared_segment(target_canonical_id, donor_id)
            segment_id = shared_segment or self._topology.segment_id_of(donor_id)
            distance = self._topology.shortest_distance_km(target_canonical_id, donor_id)
            target_profile = self._topology.profiles.get(target_canonical_id)
            donor_profile = self._topology.profiles.get(donor_id)
            sill_diff: float | None = None
            if target_profile is not None and donor_profile is not None:
                sill_diff = abs(target_profile.sill_elevation_m - donor_profile.sill_elevation_m)
            hydro_cos = self._topology.hydro_cosine(target_canonical_id, donor_id)

            if not policy.borrow_enabled:
                reasons.append("borrow_disabled_by_policy")
            if policy.same_segment_only and shared_segment is None:
                reasons.append("different_waterway_segment")
            if distance is None:
                reasons.append("no_navigable_link")
            elif distance > policy.max_radius_km + 1e-9:
                reasons.append(f"distance_{distance:.2f}km_exceeds_radius_{policy.max_radius_km:.1f}km")
            if sill_diff is not None and sill_diff > policy.max_sill_diff_m + 1e-9:
                reasons.append(f"sill_diff_{sill_diff:.2f}m_exceeds_{policy.max_sill_diff_m:.2f}m")
            if hydro_cos is not None and hydro_cos < policy.min_hydro_cosine - 1e-12:
                reasons.append(f"hydro_cosine_{hydro_cos:.3f}_below_{policy.min_hydro_cosine:.2f}")

            d_score, s_score, h_score, affinity = self._score_components(
                target_canonical_id, donor_id, distance, sill_diff, hydro_cos
            )
            if affinity < policy.min_affinity - 1e-12:
                reasons.append(f"affinity_{affinity:.3f}_below_floor_{policy.min_affinity:.2f}")

            eligible = not reasons
            weight = policy.base_weight * affinity if eligible else 0.0
            decisions.append(
                BorrowDonorDecision(
                    donor_canonical_id=donor_id,
                    eligible=eligible,
                    same_segment=shared_segment is not None,
                    segment_id=segment_id,
                    distance_km=distance,
                    sill_diff_m=sill_diff,
                    hydro_cosine=hydro_cos,
                    distance_score=d_score,
                    sill_score=s_score,
                    hydro_score=h_score,
                    affinity=affinity,
                    weight=weight,
                    exclusion_reasons=tuple(reasons),
                )
            )

        decisions.sort(key=lambda d: (not d.eligible, -d.affinity, d.donor_canonical_id))
        eligible_ids = tuple(
            d.donor_canonical_id
            for d in decisions
            if d.eligible and d.donor_canonical_id != target_canonical_id
        )[: policy.max_donors]
        # Keep only the top-max-donors eligible decisions as active; mark the rest
        # with an explicit reason so the borrowed range boundary is auditable.
        active_set = set(eligible_ids)
        finalized: list[BorrowDonorDecision] = []
        for d in decisions:
            if d.eligible and d.donor_canonical_id not in active_set:
                finalized.append(
                    BorrowDonorDecision(
                        **{**d.__dict__, "eligible": False, "weight": 0.0,
                           "exclusion_reasons": d.exclusion_reasons + ("beyond_max_donors",)}
                    )
                )
            else:
                finalized.append(d)
        return BorrowScopeDecision(
            target_canonical_id=target_canonical_id,
            borrow_enabled=policy.borrow_enabled,
            max_radius_km=policy.max_radius_km,
            same_segment_only=policy.same_segment_only,
            eligible_donor_ids=eligible_ids,
            decisions=tuple(finalized),
        )


# Concise aliases for downstream callers.
BorrowScope = BorrowScopeDecision
BorrowRangeResolver = BorrowScopeResolver


def resolve_borrow_scope(
    target_canonical_id: str,
    policy: BorrowPolicy,
    topology: BorrowTopology,
) -> BorrowScopeDecision:
    """Functional entry point for the borrow-range decision."""
    return BorrowScopeResolver(policy, topology).decide(target_canonical_id)
