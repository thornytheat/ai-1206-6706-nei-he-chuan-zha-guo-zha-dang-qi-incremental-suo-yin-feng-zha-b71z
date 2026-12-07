"""Order-invariant Disjoint Set Union canonicalization and seq deduplication."""

from __future__ import annotations

import re

from barge_lock_index.core.lock_wal_store import parse_utc_half_open

from .contracts import AliasPair, ChamberDeltaEvent, NormalizedDeltaSlot, StreamIngestReport


_DEFAULT_CODE_PATTERN = re.compile(r"^LOCK-\d{2}-[NSWE]$")


class ChamberAliasUnionFind:
    """Disjoint Set Union for chamber aliases with order-invariant representative selection."""

    def __init__(self, canonical_pattern: str = r"^LOCK-\d{2}-[NSWE]$") -> None:
        self._parent: dict[str, str] = {}
        self._best_rep: dict[str, str] = {}
        self._rank: dict[str, int] = {}
        self._pattern = re.compile(canonical_pattern) if canonical_pattern else _DEFAULT_CODE_PATTERN

    @staticmethod
    def _normalize_label(label: str) -> str:
        return re.sub(r"\s+", "", label.strip()).upper()

    def _rep_sort_key(self, label: str) -> tuple[int, int, str, str]:
        norm = self._normalize_label(label)
        is_std = 0 if self._pattern.match(norm) else 1
        is_ascii = 0 if norm.isascii() else 1
        return (is_std, is_ascii, norm, label)

    def _pick_better_rep(self, rep_a: str, rep_b: str) -> str:
        return rep_a if self._rep_sort_key(rep_a) <= self._rep_sort_key(rep_b) else rep_b

    def add(self, label: str) -> str:
        clean = label.strip()
        if clean not in self._parent:
            self._parent[clean] = clean
            self._best_rep[clean] = self._normalize_label(clean) if self._pattern.match(self._normalize_label(clean)) else clean
            self._rank[clean] = 0
        return clean

    def find_root(self, label: str) -> str:
        clean = self.add(label)
        root = clean
        while self._parent[root] != root:
            root = self._parent[root]
        curr = clean
        while curr != root:
            nxt = self._parent[curr]
            self._parent[curr] = root
            curr = nxt
        return root

    def union(self, left_label: str, right_label: str) -> str:
        """Merge two alias equivalence classes while keeping representative independent of call order."""
        root_a = self.find_root(left_label)
        root_b = self.find_root(right_label)
        if root_a == root_b:
            return self._best_rep[root_a]
        best = self._pick_better_rep(self._best_rep[root_a], self._best_rep[root_b])
        if self._rank[root_a] < self._rank[root_b]:
            self._parent[root_a] = root_b
            self._best_rep[root_b] = best
            return best
        if self._rank[root_a] > self._rank[root_b]:
            self._parent[root_b] = root_a
            self._best_rep[root_a] = best
            return best
        self._parent[root_b] = root_a
        self._rank[root_a] += 1
        self._best_rep[root_a] = best
        return best

    def canonical_of(self, label: str) -> str:
        root = self.find_root(label)
        return self._best_rep[root]

    def export_mapping(self) -> dict[str, str]:
        return {alias: self.canonical_of(alias) for alias in sorted(self._parent)}


def deduplicate_delta_stream(
    events: list[ChamberDeltaEvent],
    alias_pairs: list[AliasPair],
    canonical_pattern: str = r"^LOCK-\d{2}-[NSWE]$",
) -> StreamIngestReport:
    """Canonicalize chamber aliases via Union-Find and deduplicate events by (canonical_id, seq_no)."""
    dsu = ChamberAliasUnionFind(canonical_pattern=canonical_pattern)
    for pair in alias_pairs:
        dsu.union(pair.left_alias, pair.right_alias)
    for ev in events:
        dsu.add(ev.chamber_name)

    seen_by_key: dict[tuple[str, int], NormalizedDeltaSlot] = {}
    dedup_dropped = 0
    conflict_keys: list[str] = []

    ordered_events = sorted(
        events,
        key=lambda e: (dsu.canonical_of(e.chamber_name), e.seq_no, e.slot_id, e.start_utc),
    )

    for ev in ordered_events:
        canonical_id = dsu.canonical_of(ev.chamber_name)
        start_epoch, end_epoch = parse_utc_half_open(ev.start_utc, ev.end_utc)
        candidate = NormalizedDeltaSlot(
            canonical_id=canonical_id,
            raw_chamber_name=ev.chamber_name,
            seq_no=ev.seq_no,
            slot_id=ev.slot_id,
            start_epoch=start_epoch,
            end_epoch=end_epoch,
            water_level_m=ev.water_level_m,
            max_draft_m=ev.max_draft_m,
            queue_slack=ev.queue_slack,
            exposure_pos=ev.exposure_pos,
            hydro_vector=ev.hydro_vector,
        )
        key = (canonical_id, ev.seq_no)
        existing = seen_by_key.get(key)
        if existing is None:
            seen_by_key[key] = candidate
        else:
            dedup_dropped += 1
            if (
                existing.start_epoch != candidate.start_epoch
                or existing.end_epoch != candidate.end_epoch
                or abs(existing.water_level_m - candidate.water_level_m) > 1e-9
            ):
                conflict_keys.append(f"{canonical_id}:{ev.seq_no}")

    accepted = sorted(
        seen_by_key.values(),
        key=lambda s: (s.canonical_id, s.seq_no, s.start_epoch),
    )
    return StreamIngestReport(
        accepted_slots=accepted,
        canonical_alias_map=dsu.export_mapping(),
        dedup_dropped_count=dedup_dropped,
        conflict_seq_keys=sorted(set(conflict_keys)),
        total_input_events=len(events),
    )
