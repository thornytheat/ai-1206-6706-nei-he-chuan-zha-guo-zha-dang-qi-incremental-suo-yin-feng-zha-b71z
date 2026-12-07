"""SQLite WAL store, optimistic locking, UTC half-open intervals, and config-hash registry."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any


class LockIndexError(Exception):
    """Base structured error with machine-readable error code."""

    def __init__(self, error_code: str, message: str) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.message = message

    def to_dict(self) -> dict[str, str]:
        return {"error_code": self.error_code, "message": self.message}


class BadPayloadError(LockIndexError):
    def __init__(self, message: str) -> None:
        super().__init__("ERR_BAD_PAYLOAD", message)


class IntervalValidationError(LockIndexError):
    def __init__(self, message: str) -> None:
        super().__init__("ERR_INVALID_INTERVAL", message)


class StaleGenerationConflictError(LockIndexError):
    def __init__(self, message: str) -> None:
        super().__init__("ERR_STALE_GEN_VERSION", message)


class CycleDependencyError(LockIndexError):
    def __init__(self, message: str, cycle_path: list[str] | None = None) -> None:
        super().__init__("ERR_CYCLE_DETECTED", message)
        self.cycle_path = cycle_path or []


class RevokedSlotError(LockIndexError):
    def __init__(self, message: str) -> None:
        super().__init__("ERR_REVOKED_SLOT", message)


class ConfigConflictError(LockIndexError):
    def __init__(self, message: str) -> None:
        super().__init__("ERR_CONFIG_CONFLICT", message)


class StoragePersistenceError(LockIndexError):
    def __init__(self, message: str) -> None:
        super().__init__("ERR_STORAGE_READONLY", message)


def parse_utc_timestamp(ts_str: str) -> int:
    """Parse an ISO-8601 timestamp with explicit offset/Z into integer UTC epoch seconds."""
    if not isinstance(ts_str, str) or not ts_str.strip():
        raise IntervalValidationError("Timestamp must be a non-empty ISO-8601 string")
    raw = ts_str.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise IntervalValidationError(f"Invalid ISO-8601 timestamp: {ts_str}") from exc
    if dt.tzinfo is None:
        raise IntervalValidationError(f"Timezone offset is required in timestamp: {ts_str}")
    return int(dt.astimezone(timezone.utc).timestamp())


def parse_utc_half_open(start_iso: str, end_iso: str) -> tuple[int, int]:
    """Validate and convert [start_iso, end_iso) into UTC integer epoch second bounds."""
    start_epoch = parse_utc_timestamp(start_iso)
    end_epoch = parse_utc_timestamp(end_iso)
    if start_epoch >= end_epoch:
        raise IntervalValidationError(
            f"Half-open interval requires start < end, got [{start_iso}, {end_iso})"
        )
    return start_epoch, end_epoch


def intervals_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    """Strict half-open interval overlap check for [a_start, a_end) and [b_start, b_end)."""
    return a_start < b_end and b_start < a_end


def point_in_half_open(point: int, start_epoch: int, end_epoch: int) -> bool:
    """Check whether point belongs to half-open interval [start_epoch, end_epoch)."""
    return start_epoch <= point < end_epoch


def epoch_to_utc_iso(epoch_sec: int) -> str:
    """Render UTC integer epoch seconds as ISO-8601 Z string."""
    return datetime.fromtimestamp(int(epoch_sec), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _normalize_for_hash(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        return format(obj.normalize(), "f")
    if isinstance(obj, float):
        return round(obj, 12)
    if isinstance(obj, dict):
        return {str(k): _normalize_for_hash(v) for k, v in sorted(obj.items(), key=lambda item: str(item[0]))}
    if isinstance(obj, (list, tuple)):
        return [_normalize_for_hash(v) for v in obj]
    return obj


def canonical_config_hash(payload: dict[str, Any]) -> str:
    """Compute deterministic SHA-256 hex digest of a configuration or snapshot payload."""
    normalized = _normalize_for_hash(payload)
    encoded = json.dumps(normalized, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def atomic_write_json(target_path: str | Path, payload: dict[str, Any]) -> str:
    """Write JSON atomically via tempfile + fsync + os.replace; fail cleanly on read-only paths."""
    dest = Path(target_path)
    parent = dest.parent
    tmp_name: str | None = None
    try:
        if parent.exists() and not parent.is_dir():
            raise StoragePersistenceError(f"Export parent path is not a directory: {parent}")
        parent.mkdir(parents=True, exist_ok=True)
        serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(parent),
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as handle:
            tmp_name = handle.name
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, dest)
        return str(dest)
    except StoragePersistenceError:
        raise
    except OSError as exc:
        if tmp_name and os.path.exists(tmp_name):
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
        raise StoragePersistenceError(f"Failed atomic JSON export to {dest}: {exc}") from exc


class ConfigCacheRegistry:
    """Centralized config-hash cache barrier shared across index, search, and audit subsystems."""

    def __init__(self, initial_config_hash: str = "bootstrap", initial_gen_id: str = "gen-0") -> None:
        self._lock = threading.Lock()
        self._active_config_hash = initial_config_hash
        self._active_gen_id = initial_gen_id
        self._caches: dict[str, dict[tuple[str, str, str], Any]] = {}
        self._invalidation_counts: dict[str, int] = {}

    @property
    def active_config_hash(self) -> str:
        with self._lock:
            return self._active_config_hash

    @property
    def active_gen_id(self) -> str:
        with self._lock:
            return self._active_gen_id

    def register_subsystem(self, name: str) -> None:
        with self._lock:
            self._caches.setdefault(name, {})
            self._invalidation_counts.setdefault(name, 0)

    def get(self, subsystem: str, gen_id: str, config_hash: str, key: str) -> Any | None:
        with self._lock:
            if config_hash != self._active_config_hash or gen_id != self._active_gen_id:
                return None
            return self._caches.get(subsystem, {}).get((gen_id, config_hash, key))

    def put(self, subsystem: str, gen_id: str, config_hash: str, key: str, value: Any) -> None:
        with self._lock:
            if config_hash != self._active_config_hash or gen_id != self._active_gen_id:
                return
            bucket = self._caches.setdefault(subsystem, {})
            bucket[(gen_id, config_hash, key)] = value

    def propagate_generation_change(self, new_gen_id: str, new_config_hash: str) -> dict[str, int]:
        """Invalidate cached entries across all registered subsystems when config_hash or gen_id changes."""
        with self._lock:
            evicted: dict[str, int] = {}
            changed = (new_config_hash != self._active_config_hash) or (new_gen_id != self._active_gen_id)
            self._active_gen_id = new_gen_id
            self._active_config_hash = new_config_hash
            for subsystem, bucket in self._caches.items():
                if changed:
                    stale_keys = [
                        k for k in bucket
                        if k[0] != new_gen_id or k[1] != new_config_hash
                    ]
                    for k in stale_keys:
                        del bucket[k]
                    if stale_keys:
                        self._invalidation_counts[subsystem] = self._invalidation_counts.get(subsystem, 0) + len(stale_keys)
                    evicted[subsystem] = len(stale_keys)
                else:
                    evicted[subsystem] = 0
            return evicted

    def stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "active_gen_id": self._active_gen_id,
                "active_config_hash": self._active_config_hash,
                "entries": {k: len(v) for k, v in self._caches.items()},
                "invalidation_counts": dict(self._invalidation_counts),
            }


class LockWalStore:
    """SQLite WAL persistence layer with BEGIN IMMEDIATE optimistic generation locking."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self._io_lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        try:
            parent = self.db_path.parent
            if parent.exists() and not parent.is_dir():
                raise StoragePersistenceError(f"Database parent path is not a directory: {parent}")
            parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(self.db_path), timeout=5.0, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA foreign_keys=ON")
            return conn
        except StoragePersistenceError:
            raise
        except (sqlite3.Error, OSError) as exc:
            raise StoragePersistenceError(f"Cannot open WAL database at {self.db_path}: {exc}") from exc

    def _init_schema(self) -> None:
        with self._io_lock:
            conn = self._connect()
            try:
                conn.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS lock_gen_state (
                        id INTEGER PRIMARY KEY CHECK (id = 1),
                        active_gen_id TEXT NOT NULL,
                        active_gen_version INTEGER NOT NULL,
                        config_hash TEXT NOT NULL,
                        revoke_epoch INTEGER NOT NULL DEFAULT 0,
                        updated_at_utc TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS chamber_alias_map (
                        alias_raw TEXT PRIMARY KEY,
                        canonical_id TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS chamber_deltas (
                        canonical_id TEXT NOT NULL,
                        seq_no INTEGER NOT NULL,
                        slot_id TEXT NOT NULL,
                        start_epoch INTEGER NOT NULL,
                        end_epoch INTEGER NOT NULL,
                        payload_json TEXT NOT NULL,
                        PRIMARY KEY (canonical_id, seq_no)
                    );
                    CREATE TABLE IF NOT EXISTS revoked_tombstones (
                        tombstone_id TEXT PRIMARY KEY,
                        canonical_id TEXT NOT NULL,
                        start_epoch INTEGER NOT NULL,
                        end_epoch INTEGER NOT NULL,
                        revoke_epoch INTEGER NOT NULL,
                        slot_id TEXT NOT NULL DEFAULT '',
                        reason TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS generation_snapshots (
                        gen_id TEXT PRIMARY KEY,
                        gen_version INTEGER NOT NULL,
                        config_hash TEXT NOT NULL,
                        parent_gen_id TEXT NOT NULL,
                        snapshot_json TEXT NOT NULL,
                        created_at_utc TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS rollback_vouchers (
                        voucher_id TEXT PRIMARY KEY,
                        from_gen_id TEXT NOT NULL,
                        to_gen_id TEXT NOT NULL,
                        config_hash TEXT NOT NULL,
                        revoked_count INTEGER NOT NULL,
                        voucher_json TEXT NOT NULL,
                        created_at_utc TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS observation_records (
                        period_key TEXT NOT NULL,
                        canonical_id TEXT NOT NULL,
                        start_epoch INTEGER NOT NULL,
                        end_epoch INTEGER NOT NULL,
                        revision_no INTEGER NOT NULL,
                        record_id TEXT NOT NULL DEFAULT '',
                        source TEXT NOT NULL DEFAULT 'sensor',
                        payload_json TEXT NOT NULL,
                        updated_at_utc TEXT NOT NULL,
                        PRIMARY KEY (canonical_id, start_epoch, end_epoch)
                    );
                    CREATE TABLE IF NOT EXISTS observation_revisions (
                        revision_id INTEGER PRIMARY KEY AUTOINCREMENT,
                        period_key TEXT NOT NULL,
                        canonical_id TEXT NOT NULL,
                        revision_no INTEGER NOT NULL,
                        payload_json TEXT NOT NULL,
                        arrived_at_utc TEXT NOT NULL
                    );
                    CREATE TABLE IF NOT EXISTS stop_measure_windows (
                        window_id TEXT PRIMARY KEY,
                        canonical_id TEXT NOT NULL,
                        start_epoch INTEGER NOT NULL,
                        end_epoch INTEGER NOT NULL,
                        reason TEXT NOT NULL DEFAULT 'stop_measurement',
                        created_at_utc TEXT NOT NULL
                    );
                    """
                )
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT id FROM lock_gen_state WHERE id = 1").fetchone()
                if row is None:
                    now_iso = epoch_to_utc_iso(int(datetime.now(tz=timezone.utc).timestamp()))
                    conn.execute(
                        """
                        INSERT INTO lock_gen_state
                        (id, active_gen_id, active_gen_version, config_hash, revoke_epoch, updated_at_utc)
                        VALUES (1, 'gen-0', 1, 'bootstrap', 0, ?)
                        """,
                        (now_iso,),
                    )
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                try:
                    if conn.in_transaction:
                        conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise StoragePersistenceError(f"Failed initializing WAL schema: {exc}") from exc
            finally:
                conn.close()

    def get_gen_state(self) -> dict[str, Any]:
        with self._io_lock:
            conn = self._connect()
            try:
                row = conn.execute("SELECT * FROM lock_gen_state WHERE id = 1").fetchone()
                return dict(row) if row else {}
            finally:
                conn.close()

    def upsert_aliases(self, mapping: dict[str, str]) -> None:
        if not mapping:
            return
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.executemany(
                    "INSERT OR REPLACE INTO chamber_alias_map (alias_raw, canonical_id) VALUES (?, ?)",
                    list(mapping.items()),
                )
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                conn.execute("ROLLBACK")
                raise StoragePersistenceError(f"Failed storing chamber aliases: {exc}") from exc
            finally:
                conn.close()

    def upsert_deltas(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.executemany(
                    """
                    INSERT OR IGNORE INTO chamber_deltas
                    (canonical_id, seq_no, slot_id, start_epoch, end_epoch, payload_json)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    [
                        (
                            r["canonical_id"],
                            int(r["seq_no"]),
                            r["slot_id"],
                            int(r["start_epoch"]),
                            int(r["end_epoch"]),
                            json.dumps(r, ensure_ascii=False, sort_keys=True),
                        )
                        for r in rows
                    ],
                )
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                conn.execute("ROLLBACK")
                raise StoragePersistenceError(f"Failed storing chamber deltas: {exc}") from exc
            finally:
                conn.close()

    def append_tombstone(self, tombstone: dict[str, Any]) -> int:
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                state = conn.execute("SELECT revoke_epoch FROM lock_gen_state WHERE id = 1").fetchone()
                next_epoch = int(state["revoke_epoch"]) + 1 if state else 1
                conn.execute(
                    """
                    INSERT OR IGNORE INTO revoked_tombstones
                    (tombstone_id, canonical_id, start_epoch, end_epoch, revoke_epoch, slot_id, reason)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        tombstone["tombstone_id"],
                        tombstone["canonical_id"],
                        int(tombstone["start_epoch"]),
                        int(tombstone["end_epoch"]),
                        next_epoch,
                        tombstone.get("slot_id", ""),
                        tombstone.get("reason", "lowwater_closure"),
                    ),
                )
                conn.execute(
                    "UPDATE lock_gen_state SET revoke_epoch = ? WHERE id = 1",
                    (next_epoch,),
                )
                conn.execute("COMMIT")
                return next_epoch
            except (sqlite3.Error, OSError) as exc:
                conn.execute("ROLLBACK")
                raise StoragePersistenceError(f"Failed storing revocation tombstone: {exc}") from exc
            finally:
                conn.close()

    def load_tombstones(self) -> list[dict[str, Any]]:
        with self._io_lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM revoked_tombstones ORDER BY revoke_epoch ASC, tombstone_id ASC"
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()

    def switch_generation_optimistic(
        self,
        expected_gen_version: int,
        new_gen_id: str,
        config_hash: str,
        parent_gen_id: str,
        snapshot_payload: dict[str, Any],
    ) -> dict[str, Any]:
        """Atomically advance generation using BEGIN IMMEDIATE and optimistic version lock."""
        now_iso = epoch_to_utc_iso(int(datetime.now(tz=timezone.utc).timestamp()))
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT * FROM lock_gen_state WHERE id = 1").fetchone()
                if row is None:
                    raise StoragePersistenceError("Missing lock_gen_state row")
                current_version = int(row["active_gen_version"])
                if current_version != expected_gen_version:
                    conn.execute("ROLLBACK")
                    raise StaleGenerationConflictError(
                        f"Expected gen_version={expected_gen_version}, active_gen_version={current_version}"
                    )
                next_version = current_version + 1
                conn.execute(
                    """
                    INSERT OR REPLACE INTO generation_snapshots
                    (gen_id, gen_version, config_hash, parent_gen_id, snapshot_json, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        new_gen_id,
                        next_version,
                        config_hash,
                        parent_gen_id,
                        json.dumps(snapshot_payload, ensure_ascii=False, sort_keys=True),
                        now_iso,
                    ),
                )
                cur = conn.execute(
                    """
                    UPDATE lock_gen_state
                    SET active_gen_id = ?, active_gen_version = ?, config_hash = ?, updated_at_utc = ?
                    WHERE id = 1 AND active_gen_version = ?
                    """,
                    (new_gen_id, next_version, config_hash, now_iso, expected_gen_version),
                )
                if cur.rowcount != 1:
                    conn.execute("ROLLBACK")
                    raise StaleGenerationConflictError("Concurrent modification invalidated optimistic lock")
                conn.execute("COMMIT")
                return {
                    "active_gen_id": new_gen_id,
                    "active_gen_version": next_version,
                    "config_hash": config_hash,
                    "updated_at_utc": now_iso,
                }
            except LockIndexError:
                raise
            except (sqlite3.Error, OSError) as exc:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise StoragePersistenceError(f"Failed generation switch: {exc}") from exc
            finally:
                conn.close()

    def load_snapshot(self, gen_id: str) -> dict[str, Any] | None:
        with self._io_lock:
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM generation_snapshots WHERE gen_id = ?", (gen_id,)
                ).fetchone()
                if row is None:
                    return None
                data = dict(row)
                data["snapshot"] = json.loads(data.pop("snapshot_json"))
                return data
            finally:
                conn.close()

    def save_voucher(self, voucher: dict[str, Any]) -> None:
        now_iso = voucher.get("created_at_utc") or epoch_to_utc_iso(int(datetime.now(tz=timezone.utc).timestamp()))
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO rollback_vouchers
                    (voucher_id, from_gen_id, to_gen_id, config_hash, revoked_count, voucher_json, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        voucher["voucher_id"],
                        voucher["from_gen_id"],
                        voucher["to_gen_id"],
                        voucher["config_hash"],
                        int(voucher["revoked_count"]),
                        json.dumps(voucher, ensure_ascii=False, sort_keys=True),
                        now_iso,
                    ),
                )
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                conn.execute("ROLLBACK")
                raise StoragePersistenceError(f"Failed saving rollback voucher: {exc}") from exc
            finally:
                conn.close()

    def load_vouchers(self) -> list[dict[str, Any]]:
        with self._io_lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT voucher_json FROM rollback_vouchers ORDER BY created_at_utc ASC, voucher_id ASC"
                ).fetchall()
                return [json.loads(r["voucher_json"]) for r in rows]
            finally:
                conn.close()

    def upsert_observation_revision(self, current: dict[str, Any], history: dict[str, Any]) -> None:
        """Replace the current revision of a chamber period and append the revision history row."""
        now_iso = current.get("updated_at_utc") or epoch_to_utc_iso(
            int(datetime.now(tz=timezone.utc).timestamp())
        )
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR REPLACE INTO observation_records
                    (period_key, canonical_id, start_epoch, end_epoch, revision_no,
                     record_id, source, payload_json, updated_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        current["period_key"],
                        current["canonical_id"],
                        int(current["start_epoch"]),
                        int(current["end_epoch"]),
                        int(current["revision_no"]),
                        str(current.get("record_id", "")),
                        str(current.get("source", "sensor")),
                        json.dumps(current["payload"], ensure_ascii=False, sort_keys=True),
                        now_iso,
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO observation_revisions
                    (period_key, canonical_id, revision_no, payload_json, arrived_at_utc)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        history["period_key"],
                        history["canonical_id"],
                        int(history["revision_no"]),
                        json.dumps(history["payload"], ensure_ascii=False, sort_keys=True),
                        str(history.get("arrived_at_utc") or now_iso),
                    ),
                )
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                conn.execute("ROLLBACK")
                raise StoragePersistenceError(f"Failed storing observation revision: {exc}") from exc
            finally:
                conn.close()

    def load_observation_records(self) -> list[dict[str, Any]]:
        """Load the latest revision of every observed chamber period."""
        with self._io_lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM observation_records ORDER BY canonical_id ASC, start_epoch ASC"
                ).fetchall()
                result: list[dict[str, Any]] = []
                for row in rows:
                    item = dict(row)
                    item["payload"] = json.loads(item.pop("payload_json"))
                    result.append(item)
                return result
            finally:
                conn.close()

    def insert_stop_window(self, window: dict[str, Any]) -> None:
        """Persist a stop-measurement window (idempotent by window_id)."""
        now_iso = epoch_to_utc_iso(int(datetime.now(tz=timezone.utc).timestamp()))
        with self._io_lock:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                conn.execute(
                    """
                    INSERT OR IGNORE INTO stop_measure_windows
                    (window_id, canonical_id, start_epoch, end_epoch, reason, created_at_utc)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        window["window_id"],
                        window["canonical_id"],
                        int(window["start_epoch"]),
                        int(window["end_epoch"]),
                        str(window.get("reason", "stop_measurement")),
                        window.get("created_at_utc") or now_iso,
                    ),
                )
                conn.execute("COMMIT")
            except (sqlite3.Error, OSError) as exc:
                conn.execute("ROLLBACK")
                raise StoragePersistenceError(f"Failed storing stop-measure window: {exc}") from exc
            finally:
                conn.close()

    def load_stop_windows(self) -> list[dict[str, Any]]:
        with self._io_lock:
            conn = self._connect()
            try:
                rows = conn.execute(
                    "SELECT * FROM stop_measure_windows ORDER BY start_epoch ASC, window_id ASC"
                ).fetchall()
                return [dict(r) for r in rows]
            finally:
                conn.close()
