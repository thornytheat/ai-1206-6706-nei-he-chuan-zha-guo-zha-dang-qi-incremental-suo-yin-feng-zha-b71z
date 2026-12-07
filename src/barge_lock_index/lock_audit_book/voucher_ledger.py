"""Decimal quota conservation, config-hash voucher archive, and atomic JSON export."""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any

from barge_lock_index.core.lock_wal_store import (
    BadPayloadError,
    ConfigCacheRegistry,
    atomic_write_json,
    canonical_config_hash,
    epoch_to_utc_iso,
)

from .contracts import QuotaAllocation, RollbackVoucher, VoucherArchiveReport


def allocate_chamber_quotas_decimal(
    total_slots: int,
    chamber_weights: dict[str, str | Decimal | float],
    quantum: str = "0.0001",
) -> list[QuotaAllocation]:
    """Allocate integer slot quotas and exact Decimal shares via largest-remainder conservation."""
    if total_slots < 0:
        raise BadPayloadError("total_slots must be non-negative")
    if not chamber_weights:
        return []
    dec_quantum = Decimal(quantum)
    ordered = sorted(chamber_weights.items(), key=lambda item: item[0])
    dec_weights = [(cid, Decimal(str(w))) for cid, w in ordered]
    total_weight = sum(w for _, w in dec_weights)
    if total_weight <= Decimal("0"):
        raise BadPayloadError("Sum of chamber weights must be positive")

    # Conserve Decimal shares summing to 1.0000
    raw_shares = [(cid, w / total_weight) for cid, w in dec_weights]
    q_one = Decimal("1").quantize(dec_quantum)
    floored_shares = [
        (cid, (share).quantize(dec_quantum, rounding=ROUND_DOWN), share - (share).quantize(dec_quantum, rounding=ROUND_DOWN))
        for cid, share in raw_shares
    ]
    units_needed = int(((q_one - sum(s for _, s, _ in floored_shares)) / dec_quantum).to_integral_value())
    ranked_share_idx = sorted(
        range(len(floored_shares)),
        key=lambda i: (-floored_shares[i][2], floored_shares[i][0]),
    )
    final_shares = [s for _, s, _ in floored_shares]
    for idx in ranked_share_idx[: max(0, units_needed)]:
        final_shares[idx] += dec_quantum

    # Conserve integer slot counts summing to total_slots
    raw_slots = [(cid, Decimal(total_slots) * (w / total_weight)) for cid, w in dec_weights]
    floored_slots = [int(val.to_integral_value(rounding=ROUND_DOWN)) for _, val in raw_slots]
    remainders = [
        (idx, raw_slots[idx][1] - Decimal(floored_slots[idx]), raw_slots[idx][0])
        for idx in range(len(raw_slots))
    ]
    slot_deficit = total_slots - sum(floored_slots)
    remainders.sort(key=lambda item: (-item[1], item[2]))
    for idx, _, _ in remainders[: max(0, slot_deficit)]:
        floored_slots[idx] += 1

    return [
        QuotaAllocation(
            canonical_id=ordered[i][0],
            allocated_slots=floored_slots[i],
            exact_share=format(final_shares[i], "f"),
        )
        for i in range(len(ordered))
    ]


class VoucherLedger:
    """In-memory + cache-aware ledger for rollback vouchers and atomic exports."""

    SUBSYSTEM_NAME = "lock_audit_book"

    def __init__(
        self,
        cache_registry: ConfigCacheRegistry | None = None,
        initial_vouchers: list[dict[str, Any]] | None = None,
        quota_quantum: str = "0.0001",
    ) -> None:
        self._cache = cache_registry or ConfigCacheRegistry()
        self._cache.register_subsystem(self.SUBSYSTEM_NAME)
        self._vouchers: list[dict[str, Any]] = list(initial_vouchers or [])
        self._quantum = quota_quantum

    def create_voucher(
        self,
        action: str,
        from_gen_id: str,
        to_gen_id: str,
        gen_version: int,
        config_hash: str,
        revoke_epoch: int,
        revoked_slot_ids: list[str],
        chamber_slot_counts: dict[str, int],
    ) -> RollbackVoucher:
        now_iso = epoch_to_utc_iso(int(datetime.now(tz=timezone.utc).timestamp()))
        total_active = sum(max(0, int(v)) for v in chamber_slot_counts.values())
        quotas: list[QuotaAllocation] = []
        if total_active > 0 and chamber_slot_counts:
            weights = {k: Decimal(str(max(0, int(v)))) for k, v in chamber_slot_counts.items() if int(v) > 0}
            if weights:
                quotas = allocate_chamber_quotas_decimal(total_active, weights, quantum=self._quantum)

        sorted_revoked = tuple(sorted(set(revoked_slot_ids)))
        core_body = {
            "action": action,
            "from_gen_id": from_gen_id,
            "to_gen_id": to_gen_id,
            "gen_version": gen_version,
            "config_hash": config_hash,
            "revoke_epoch": revoke_epoch,
            "revoked_slot_ids": list(sorted_revoked),
            "quota_allocations": [q.to_dict() for q in quotas],
        }
        digest = canonical_config_hash(core_body)
        voucher_id = f"VCH-{gen_version:04d}-{digest[:10]}"
        voucher = RollbackVoucher(
            voucher_id=voucher_id,
            action=action,
            from_gen_id=from_gen_id,
            to_gen_id=to_gen_id,
            gen_version=gen_version,
            config_hash=config_hash,
            revoke_epoch=revoke_epoch,
            revoked_slot_ids=sorted_revoked,
            revoked_count=len(sorted_revoked),
            quota_allocations=tuple(quotas),
            voucher_digest=digest,
            created_at_utc=now_iso,
        )
        self._vouchers.append(voucher.to_dict())
        return voucher

    def query_book(self, gen_id: str, gen_version: int, config_hash: str) -> VoucherArchiveReport:
        cache_key = f"book|v={gen_version}|count={len(self._vouchers)}"
        cached = self._cache.get(self.SUBSYSTEM_NAME, gen_id, config_hash, cache_key)
        if cached is not None:
            return VoucherArchiveReport(
                active_gen_id=gen_id,
                active_gen_version=gen_version,
                config_hash=config_hash,
                cache_hit=True,
                vouchers=list(cached),
            )
        snapshot_list = list(self._vouchers)
        self._cache.put(self.SUBSYSTEM_NAME, gen_id, config_hash, cache_key, snapshot_list)
        return VoucherArchiveReport(
            active_gen_id=gen_id,
            active_gen_version=gen_version,
            config_hash=config_hash,
            cache_hit=False,
            vouchers=snapshot_list,
        )

    def export_book(self, export_path: str | Path, gen_id: str, gen_version: int, config_hash: str) -> VoucherArchiveReport:
        report = self.query_book(gen_id=gen_id, gen_version=gen_version, config_hash=config_hash)
        payload = report.to_dict()
        written = atomic_write_json(export_path, payload)
        report.exported_path = written
        return report
