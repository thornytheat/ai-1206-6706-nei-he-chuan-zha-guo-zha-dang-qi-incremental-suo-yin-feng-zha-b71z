"""Public service facade for rollback voucher archiving and atomic JSON export."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from barge_lock_index.core.lock_wal_store import ConfigCacheRegistry, LockWalStore

from .contracts import QuotaAllocation, RollbackVoucher, VoucherArchiveReport
from .voucher_ledger import VoucherLedger, allocate_chamber_quotas_decimal


class LockAuditBookService:
    """Archives generation switch/rollback vouchers and exports atomic JSON audit trails."""

    def __init__(
        self,
        store: LockWalStore | None = None,
        cache_registry: ConfigCacheRegistry | None = None,
        quota_quantum: str = "0.0001",
    ) -> None:
        self._store = store
        initial = store.load_vouchers() if store is not None else []
        self._ledger = VoucherLedger(
            cache_registry=cache_registry,
            initial_vouchers=initial,
            quota_quantum=quota_quantum,
        )

    def record_voucher(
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
        voucher = self._ledger.create_voucher(
            action=action,
            from_gen_id=from_gen_id,
            to_gen_id=to_gen_id,
            gen_version=gen_version,
            config_hash=config_hash,
            revoke_epoch=revoke_epoch,
            revoked_slot_ids=revoked_slot_ids,
            chamber_slot_counts=chamber_slot_counts,
        )
        if self._store is not None:
            self._store.save_voucher(voucher.to_dict())
        return voucher

    def get_book(
        self,
        gen_id: str,
        gen_version: int,
        config_hash: str,
        export_path: str | Path | None = None,
    ) -> VoucherArchiveReport:
        if export_path is not None:
            return self._ledger.export_book(
                export_path=export_path,
                gen_id=gen_id,
                gen_version=gen_version,
                config_hash=config_hash,
            )
        return self._ledger.query_book(gen_id=gen_id, gen_version=gen_version, config_hash=config_hash)

    @staticmethod
    def allocate_quotas(
        total_slots: int,
        chamber_weights: dict[str, Any],
        quantum: str = "0.0001",
    ) -> list[QuotaAllocation]:
        return allocate_chamber_quotas_decimal(total_slots, chamber_weights, quantum=quantum)
