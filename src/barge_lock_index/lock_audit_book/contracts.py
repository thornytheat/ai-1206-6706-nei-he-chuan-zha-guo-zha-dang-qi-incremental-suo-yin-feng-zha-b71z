"""Public data contracts for rollback vouchers, quota conservation, and audit exports."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class QuotaAllocation:
    """Conserved berth slot quota assigned to a canonical chamber."""

    canonical_id: str
    allocated_slots: int
    exact_share: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "canonical_id": self.canonical_id,
            "allocated_slots": self.allocated_slots,
            "exact_share": self.exact_share,
        }


@dataclass(frozen=True)
class RollbackVoucher:
    """Immutable audit voucher binding a generation transition to config_hash and revocations."""

    voucher_id: str
    action: str
    from_gen_id: str
    to_gen_id: str
    gen_version: int
    config_hash: str
    revoke_epoch: int
    revoked_slot_ids: tuple[str, ...]
    revoked_count: int
    quota_allocations: tuple[QuotaAllocation, ...]
    voucher_digest: str
    created_at_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "voucher_id": self.voucher_id,
            "action": self.action,
            "from_gen_id": self.from_gen_id,
            "to_gen_id": self.to_gen_id,
            "gen_version": self.gen_version,
            "config_hash": self.config_hash,
            "revoke_epoch": self.revoke_epoch,
            "revoked_slot_ids": list(self.revoked_slot_ids),
            "revoked_count": self.revoked_count,
            "quota_allocations": [q.to_dict() for q in self.quota_allocations],
            "voucher_digest": self.voucher_digest,
            "created_at_utc": self.created_at_utc,
        }


@dataclass
class VoucherArchiveReport:
    """Snapshot view of the rollback voucher ledger and cache state."""

    active_gen_id: str
    active_gen_version: int
    config_hash: str
    cache_hit: bool
    vouchers: list[dict[str, Any]] = field(default_factory=list)
    exported_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_gen_id": self.active_gen_id,
            "active_gen_version": self.active_gen_version,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "voucher_count": len(self.vouchers),
            "vouchers": list(self.vouchers),
            "exported_path": self.exported_path,
        }
