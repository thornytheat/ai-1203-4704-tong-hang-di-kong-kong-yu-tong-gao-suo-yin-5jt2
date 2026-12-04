"""Functional SQLite WAL ledger and atomic JSON dump helpers for NOTAM indexing."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_LEDGER_LOCKS: dict[str, threading.RLock] = {}
_LOCK_REGISTRY_GUARD = threading.Lock()


class EpochConflictError(RuntimeError):
    """Raised when an optimistic-lock mutation targets an outdated index epoch."""

    def __init__(self, expected_epoch: int, actual_epoch: int, operation: str) -> None:
        self.expected_epoch = expected_epoch
        self.actual_epoch = actual_epoch
        self.operation = operation
        super().__init__(
            f"Epoch mismatch during {operation}: expected={expected_epoch}, actual={actual_epoch}"
        )


def ledger_lock_for(db_file: Path) -> threading.RLock:
    """Return process-level reentrant lock keyed by canonical SQLite file path."""
    key = str(db_file.resolve())
    with _LOCK_REGISTRY_GUARD:
        lock = _LEDGER_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _LEDGER_LOCKS[key] = lock
        return lock


def now_utc_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def open_wal_connection(db_file: str | Path) -> sqlite3.Connection:
    """Open SQLite connection configured with WAL mode, foreign keys, and busy timeout."""
    path = Path(db_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(path), timeout=25.0, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode = WAL;")
    connection.execute("PRAGMA synchronous = NORMAL;")
    connection.execute("PRAGMA foreign_keys = ON;")
    connection.execute("PRAGMA busy_timeout = 5000;")
    return connection


def bootstrap_ledger_schema(db_file: str | Path) -> None:
    """Create SQLite tables for epochs, delta segments, materialized snapshots, and receipts."""
    path = Path(db_file)
    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS index_epochs (
                    epoch_id INTEGER PRIMARY KEY,
                    parent_epoch INTEGER NOT NULL,
                    batch_code TEXT NOT NULL,
                    operation_kind TEXT NOT NULL,
                    issuer TEXT NOT NULL,
                    reverted_batch TEXT NOT NULL DEFAULT '',
                    snapshot_digest TEXT NOT NULL,
                    active_count INTEGER NOT NULL,
                    created_utc TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS epoch_delta_items (
                    epoch_id INTEGER NOT NULL,
                    notam_id TEXT NOT NULL,
                    action TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    PRIMARY KEY (epoch_id, notam_id),
                    FOREIGN KEY (epoch_id) REFERENCES index_epochs(epoch_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS epoch_active_snapshot (
                    epoch_id INTEGER NOT NULL,
                    notam_id TEXT NOT NULL,
                    grid_cells_json TEXT NOT NULL,
                    lower_m INTEGER NOT NULL,
                    upper_m INTEGER NOT NULL,
                    effective_epoch_s INTEGER NOT NULL,
                    expiry_epoch_s INTEGER NOT NULL,
                    restriction_type TEXT NOT NULL,
                    summary TEXT NOT NULL,
                    slot_rank INTEGER NOT NULL,
                    record_json TEXT NOT NULL,
                    PRIMARY KEY (epoch_id, notam_id),
                    FOREIGN KEY (epoch_id) REFERENCES index_epochs(epoch_id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS dispatch_receipts (
                    receipt_id TEXT PRIMARY KEY,
                    flight_plan_id TEXT NOT NULL,
                    dispatcher TEXT NOT NULL,
                    active_epoch INTEGER NOT NULL,
                    status_code TEXT NOT NULL,
                    hit_count INTEGER NOT NULL,
                    rollback_origin TEXT NOT NULL,
                    receipt_json TEXT NOT NULL,
                    issued_utc TEXT NOT NULL
                );

                CREATE TABLE IF NOT EXISTS quarantine_registry (
                    notam_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    reason_codes_json TEXT NOT NULL,
                    raw_record_json TEXT NOT NULL,
                    evidence_json TEXT NOT NULL,
                    first_batch_code TEXT NOT NULL,
                    first_epoch_id INTEGER NOT NULL,
                    registered_utc TEXT NOT NULL,
                    updated_utc TEXT NOT NULL,
                    correction_batch_code TEXT NOT NULL DEFAULT '',
                    correction_epoch_id INTEGER NOT NULL DEFAULT 0,
                    correction_withdrawn INTEGER NOT NULL DEFAULT 0,
                    corrected_record_json TEXT NOT NULL DEFAULT '{}'
                );

                CREATE INDEX IF NOT EXISTS idx_snapshot_epoch ON epoch_active_snapshot(epoch_id);
                CREATE INDEX IF NOT EXISTS idx_receipt_issued ON dispatch_receipts(issued_utc DESC);
                CREATE INDEX IF NOT EXISTS idx_quarantine_status ON quarantine_registry(status);
                """
            )
        finally:
            conn.close()


def query_wal_mode(db_file: str | Path) -> str:
    conn = open_wal_connection(db_file)
    try:
        row = conn.execute("PRAGMA journal_mode;").fetchone()
        return str(row[0]).lower() if row else ""
    finally:
        conn.close()


def current_head_epoch(db_file: str | Path) -> int:
    conn = open_wal_connection(db_file)
    try:
        row = conn.execute("SELECT COALESCE(MAX(epoch_id), 0) AS head FROM index_epochs;").fetchone()
        return int(row["head"]) if row else 0
    finally:
        conn.close()


def compute_snapshot_digest(active_records: list[dict[str, Any]]) -> str:
    """Compute canonical SHA-256 integrity hash over sorted active NOTAM records."""
    ordered = sorted(active_records, key=lambda rec: str(rec["notam_id"]))
    encoded = json.dumps(ordered, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def commit_new_epoch(
    db_file: str | Path,
    expected_epoch: int,
    batch_code: str,
    operation_kind: str,
    issuer: str,
    delta_items: list[tuple[str, str, dict[str, Any]]],
    active_records: list[dict[str, Any]],
    reverted_batch: str = "",
) -> dict[str, Any]:
    """Atomically commit next monotonic epoch after verifying expected_epoch lock."""
    path = Path(db_file)
    snapshot_digest = compute_snapshot_digest(active_records)
    created_utc = now_utc_iso()

    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute("SELECT COALESCE(MAX(epoch_id), 0) AS head FROM index_epochs;").fetchone()
            actual_head = int(row["head"]) if row else 0
            if actual_head != expected_epoch:
                conn.execute("ROLLBACK;")
                raise EpochConflictError(expected_epoch, actual_head, operation_kind)

            next_epoch = actual_head + 1
            conn.execute(
                """
                INSERT INTO index_epochs (
                    epoch_id, parent_epoch, batch_code, operation_kind, issuer,
                    reverted_batch, snapshot_digest, active_count, created_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    next_epoch,
                    actual_head,
                    batch_code,
                    operation_kind,
                    issuer,
                    reverted_batch,
                    snapshot_digest,
                    len(active_records),
                    created_utc,
                ),
            )
            if delta_items:
                conn.executemany(
                    """
                    INSERT INTO epoch_delta_items (epoch_id, notam_id, action, payload_json)
                    VALUES (?, ?, ?, ?);
                    """,
                    [
                        (next_epoch, nid, act, json.dumps(payload, ensure_ascii=False))
                        for nid, act, payload in delta_items
                    ],
                )
            if active_records:
                conn.executemany(
                    """
                    INSERT INTO epoch_active_snapshot (
                        epoch_id, notam_id, grid_cells_json, lower_m, upper_m,
                        effective_epoch_s, expiry_epoch_s, restriction_type,
                        summary, slot_rank, record_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    [
                        (
                            next_epoch,
                            str(rec["notam_id"]),
                            json.dumps(list(rec["grid_cells"]), ensure_ascii=False),
                            int(rec["lower_m"]),
                            int(rec["upper_m"]),
                            int(rec["effective_epoch_s"]),
                            int(rec["expiry_epoch_s"]),
                            str(rec["restriction_type"]),
                            str(rec["summary"]),
                            int(rec.get("slot_rank", 1)),
                            json.dumps(rec, ensure_ascii=False),
                        )
                        for rec in active_records
                    ],
                )
            conn.execute("COMMIT;")
            return {
                "epoch_id": next_epoch,
                "parent_epoch": actual_head,
                "batch_code": batch_code,
                "operation_kind": operation_kind,
                "issuer": issuer,
                "reverted_batch": reverted_batch,
                "snapshot_digest": snapshot_digest,
                "active_count": len(active_records),
                "created_utc": created_utc,
            }
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()


def fetch_epoch_header(db_file: str | Path, epoch_id: int | None = None) -> dict[str, Any] | None:
    conn = open_wal_connection(db_file)
    try:
        if epoch_id is None:
            row = conn.execute("SELECT * FROM index_epochs ORDER BY epoch_id DESC LIMIT 1;").fetchone()
        else:
            row = conn.execute("SELECT * FROM index_epochs WHERE epoch_id = ?;", (epoch_id,)).fetchone()
        return dict(row) if row is not None else None
    finally:
        conn.close()


def fetch_all_epoch_headers(db_file: str | Path) -> list[dict[str, Any]]:
    conn = open_wal_connection(db_file)
    try:
        rows = conn.execute("SELECT * FROM index_epochs ORDER BY epoch_id ASC;").fetchall()
        return [dict(r) for r in rows]
    finally:
        conn.close()


def fetch_epoch_snapshot_records(db_file: str | Path, epoch_id: int) -> list[dict[str, Any]]:
    conn = open_wal_connection(db_file)
    try:
        rows = conn.execute(
            "SELECT record_json FROM epoch_active_snapshot WHERE epoch_id = ? ORDER BY notam_id ASC;",
            (epoch_id,),
        ).fetchall()
        return [json.loads(str(r["record_json"])) for r in rows]
    finally:
        conn.close()


def fetch_epoch_deltas(db_file: str | Path, epoch_id: int) -> list[dict[str, Any]]:
    conn = open_wal_connection(db_file)
    try:
        rows = conn.execute(
            "SELECT notam_id, action, payload_json FROM epoch_delta_items WHERE epoch_id = ? ORDER BY notam_id ASC;",
            (epoch_id,),
        ).fetchall()
        return [
            {
                "notam_id": str(r["notam_id"]),
                "action": str(r["action"]),
                "payload": json.loads(str(r["payload_json"])),
            }
            for r in rows
        ]
    finally:
        conn.close()


def persist_receipt_row(db_file: str | Path, row: dict[str, Any]) -> None:
    path = Path(db_file)
    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT OR REPLACE INTO dispatch_receipts (
                    receipt_id, flight_plan_id, dispatcher, active_epoch,
                    status_code, hit_count, rollback_origin, receipt_json, issued_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    row["receipt_id"],
                    row["flight_plan_id"],
                    row["dispatcher"],
                    int(row["active_epoch"]),
                    row["status_code"],
                    int(row["hit_count"]),
                    row["rollback_origin"],
                    json.dumps(row["payload"], ensure_ascii=False),
                    row["issued_utc"],
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()


def query_receipt_by_id(db_file: str | Path, receipt_id: str) -> dict[str, Any] | None:
    conn = open_wal_connection(db_file)
    try:
        row = conn.execute(
            "SELECT receipt_json FROM dispatch_receipts WHERE receipt_id = ?;",
            (receipt_id,),
        ).fetchone()
        return json.loads(str(row["receipt_json"])) if row is not None else None
    finally:
        conn.close()


def query_recent_receipts(db_file: str | Path, limit: int = 30) -> list[dict[str, Any]]:
    conn = open_wal_connection(db_file)
    try:
        rows = conn.execute(
            "SELECT receipt_json FROM dispatch_receipts ORDER BY issued_utc DESC, receipt_id DESC LIMIT ?;",
            (max(1, int(limit)),),
        ).fetchall()
        return [json.loads(str(r["receipt_json"])) for r in rows]
    finally:
        conn.close()


def _quarantine_row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "notam_id": str(row["notam_id"]),
        "status": str(row["status"]),
        "reason_codes": json.loads(str(row["reason_codes_json"])),
        "raw_record": json.loads(str(row["raw_record_json"])),
        "evidence": json.loads(str(row["evidence_json"])),
        "first_batch_code": str(row["first_batch_code"]),
        "first_epoch_id": int(row["first_epoch_id"]),
        "registered_utc": str(row["registered_utc"]),
        "updated_utc": str(row["updated_utc"]),
        "correction_batch_code": str(row["correction_batch_code"]),
        "correction_epoch_id": int(row["correction_epoch_id"]),
        "correction_withdrawn": bool(row["correction_withdrawn"]),
        "corrected_record": json.loads(str(row["corrected_record_json"])) if row["corrected_record_json"] else {},
    }


def upsert_quarantine_entries(db_file: str | Path, entries: list[dict[str, Any]]) -> None:
    """Insert or reset quarantine registry rows to PENDING under an atomic write lock."""
    if not entries:
        return
    path = Path(db_file)
    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            for entry in entries:
                now = now_utc_iso()
                existing = conn.execute(
                    "SELECT notam_id, registered_utc FROM quarantine_registry WHERE notam_id = ?;",
                    (entry["notam_id"],),
                ).fetchone()
                registered_utc = str(existing["registered_utc"]) if existing is not None else now
                conn.execute(
                    """
                    INSERT INTO quarantine_registry (
                        notam_id, status, reason_codes_json, raw_record_json, evidence_json,
                        first_batch_code, first_epoch_id, registered_utc, updated_utc,
                        correction_batch_code, correction_epoch_id, correction_withdrawn,
                        corrected_record_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', 0, 0, '{}')
                    ON CONFLICT(notam_id) DO UPDATE SET
                        status=excluded.status,
                        reason_codes_json=excluded.reason_codes_json,
                        raw_record_json=excluded.raw_record_json,
                        evidence_json=excluded.evidence_json,
                        first_batch_code=excluded.first_batch_code,
                        first_epoch_id=excluded.first_epoch_id,
                        registered_utc=excluded.registered_utc,
                        updated_utc=excluded.updated_utc,
                        correction_batch_code='',
                        correction_epoch_id=0,
                        correction_withdrawn=0,
                        corrected_record_json='{}';
                    """,
                    (
                        entry["notam_id"],
                        entry["status"],
                        json.dumps(entry["reason_codes"], ensure_ascii=False),
                        json.dumps(entry["raw_record"], ensure_ascii=False),
                        json.dumps(entry["evidence"], ensure_ascii=False),
                        entry["first_batch_code"],
                        int(entry["first_epoch_id"]),
                        registered_utc,
                        now,
                    ),
                )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()


def mark_quarantine_corrected(
    db_file: str | Path,
    notam_ids: list[str],
    correction_batch_code: str,
    correction_epoch_id: int,
    corrected_records: dict[str, dict[str, Any]],
) -> int:
    """Move only the targeted PENDING quarantine rows to CORRECTED; returns number updated."""
    if not notam_ids:
        return 0
    path = Path(db_file)
    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            updated = 0
            now = now_utc_iso()
            for nid in notam_ids:
                cur = conn.execute(
                    """
                    UPDATE quarantine_registry
                    SET status = 'CORRECTED',
                        correction_batch_code = ?,
                        correction_epoch_id = ?,
                        correction_withdrawn = 0,
                        corrected_record_json = ?,
                        updated_utc = ?
                    WHERE notam_id = ? AND status = 'PENDING';
                    """,
                    (
                        correction_batch_code,
                        int(correction_epoch_id),
                        json.dumps(corrected_records.get(nid, {}), ensure_ascii=False),
                        now,
                        nid,
                    ),
                )
                updated += cur.rowcount
            conn.execute("COMMIT;")
            return updated
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()


def mark_quarantine_withdrawn(db_file: str | Path, notam_ids: list[str]) -> int:
    """Re-open PENDING status for the targeted CORRECTED rows when their correction is withdrawn."""
    if not notam_ids:
        return 0
    path = Path(db_file)
    with ledger_lock_for(path):
        conn = open_wal_connection(path)
        try:
            conn.execute("BEGIN IMMEDIATE;")
            updated = 0
            now = now_utc_iso()
            for nid in notam_ids:
                cur = conn.execute(
                    """
                    UPDATE quarantine_registry
                    SET status = 'PENDING',
                        correction_withdrawn = 1,
                        updated_utc = ?
                    WHERE notam_id = ? AND status = 'CORRECTED';
                    """,
                    (now, nid),
                )
                updated += cur.rowcount
            conn.execute("COMMIT;")
            return updated
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            conn.close()


def fetch_pending_quarantine_rows(db_file: str | Path) -> list[dict[str, Any]]:
    """Return all currently PENDING quarantine rows (the only ones that can block clearance)."""
    conn = open_wal_connection(db_file)
    try:
        rows = conn.execute(
            "SELECT * FROM quarantine_registry WHERE status = 'PENDING' ORDER BY notam_id ASC;"
        ).fetchall()
        return [_quarantine_row_to_dict(r) for r in rows]
    finally:
        conn.close()


def fetch_all_quarantine_rows(db_file: str | Path) -> list[dict[str, Any]]:
    """Return the full quarantine registry audit trail ordered by NOTAM id."""
    conn = open_wal_connection(db_file)
    try:
        rows = conn.execute(
            "SELECT * FROM quarantine_registry ORDER BY notam_id ASC;"
        ).fetchall()
        return [_quarantine_row_to_dict(r) for r in rows]
    finally:
        conn.close()


def fetch_quarantine_row(db_file: str | Path, notam_id: str) -> dict[str, Any] | None:
    conn = open_wal_connection(db_file)
    try:
        row = conn.execute(
            "SELECT * FROM quarantine_registry WHERE notam_id = ?;",
            (notam_id,),
        ).fetchone()
        return _quarantine_row_to_dict(row) if row is not None else None
    finally:
        conn.close()


def atomic_dump_json(destination: Path, document: dict[str, Any]) -> Path:
    """Write JSON atomically via sibling temporary file + fsync + os.replace."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(document, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_file = tempfile.mkstemp(prefix=".notam_dump_", suffix=".tmp", dir=str(destination.parent))
    tmp_path = Path(tmp_file)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp_path, destination)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return destination
