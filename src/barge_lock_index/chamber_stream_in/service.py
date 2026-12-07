"""Public service facade for chamber schedule delta stream ingestion."""

from __future__ import annotations

from typing import Any

from barge_lock_index.core.lock_wal_store import LockWalStore

from .alias_union_find import ChamberAliasUnionFind, deduplicate_delta_stream
from .contracts import AliasPair, ChamberDeltaEvent, StreamIngestReport


class ChamberStreamService:
    """Ingests chamber schedule deltas, unifies aliases, and persists deduplicated slots."""

    def __init__(
        self,
        store: LockWalStore | None = None,
        seed_aliases: list[list[str] | tuple[str, str]] | None = None,
        canonical_pattern: str = r"^LOCK-\d{2}-[NSWE]$",
    ) -> None:
        self._store = store
        self._canonical_pattern = canonical_pattern
        self._seed_pairs = [AliasPair.from_raw(p) for p in (seed_aliases or [])]

    def resolve_canonical_chamber(
        self,
        chamber_name: str,
        extra_aliases: list[list[str] | tuple[str, str]] | None = None,
    ) -> str:
        """Resolve a single chamber name against seeded and extra equivalence pairs."""
        dsu = ChamberAliasUnionFind(canonical_pattern=self._canonical_pattern)
        for pair in self._seed_pairs:
            dsu.union(pair.left_alias, pair.right_alias)
        for raw_pair in extra_aliases or []:
            parsed = AliasPair.from_raw(raw_pair)
            dsu.union(parsed.left_alias, parsed.right_alias)
        return dsu.canonical_of(chamber_name)

    def ingest_batch(
        self,
        raw_deltas: list[dict[str, Any]],
        raw_alias_pairs: list[list[str] | tuple[str, str]] | None = None,
    ) -> StreamIngestReport:
        """Validate, canonicalize, deduplicate, and optionally persist a batch of deltas."""
        alias_pairs = list(self._seed_pairs)
        for raw_pair in raw_alias_pairs or []:
            alias_pairs.append(AliasPair.from_raw(raw_pair))

        events = [ChamberDeltaEvent.from_dict(item) for item in raw_deltas]
        report = deduplicate_delta_stream(
            events=events,
            alias_pairs=alias_pairs,
            canonical_pattern=self._canonical_pattern,
        )

        if self._store is not None:
            self._store.upsert_aliases(report.canonical_alias_map)
            self._store.upsert_deltas([slot.to_dict() for slot in report.accepted_slots])

        return report
