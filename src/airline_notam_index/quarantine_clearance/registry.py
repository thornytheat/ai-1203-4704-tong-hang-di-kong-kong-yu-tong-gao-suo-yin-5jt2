"""Persistence service for the quarantined NOTAM registry and correction lifecycle."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Sequence

from ..notam_ledger import (
    bootstrap_ledger_schema,
    fetch_all_quarantine_rows,
    fetch_pending_quarantine_rows,
    fetch_quarantine_row,
    mark_quarantine_corrected,
    mark_quarantine_withdrawn,
    upsert_quarantine_entries,
)
from ..notam_parser.contracts import QuarantinedNotamItem
from .service import extract_quarantine_evidence

STATUS_PENDING = "PENDING"
STATUS_CORRECTED = "CORRECTED"


class QuarantineRegistry:
    """Tracks quarantined bulletins and their PENDING -> CORRECTED -> (withdrawn) lifecycle."""

    def __init__(self, db_file: str | Path) -> None:
        self._db_file = Path(db_file)
        bootstrap_ledger_schema(self._db_file)

    def register_quarantined(
        self,
        batch_code: str,
        epoch_id: int,
        quarantined: Sequence[QuarantinedNotamItem],
    ) -> int:
        """Persist newly quarantined bulletins as PENDING, extracting usable evidence."""
        entries: list[dict[str, Any]] = []
        for item in quarantined:
            notam_id = str(item.raw_notam_id).strip().upper() or "MISSING"
            evidence = extract_quarantine_evidence(
                notam_id, item.reason_codes, item.raw_record
            )
            entries.append(
                {
                    "notam_id": notam_id,
                    "status": STATUS_PENDING,
                    "reason_codes": list(item.reason_codes),
                    "raw_record": dict(item.raw_record),
                    "evidence": evidence.as_dict(),
                    "first_batch_code": batch_code,
                    "first_epoch_id": int(epoch_id),
                }
            )
        upsert_quarantine_entries(self._db_file, entries)
        return len(entries)

    def mark_corrected(
        self,
        notam_ids: Sequence[str],
        correction_batch_code: str,
        correction_epoch_id: int,
        corrected_records: dict[str, dict[str, Any]],
    ) -> int:
        """Release the PENDING state of only the bulletins covered by this correction batch."""
        normalized = [str(n).strip().upper() for n in notam_ids if str(n).strip()]
        return mark_quarantine_corrected(
            self._db_file,
            normalized,
            correction_batch_code,
            correction_epoch_id,
            corrected_records,
        )

    def withdraw_corrections(self, notam_ids: Sequence[str]) -> int:
        """Re-open PENDING state for the corrected bulletins whose correction was withdrawn."""
        normalized = [str(n).strip().upper() for n in notam_ids if str(n).strip()]
        return mark_quarantine_withdrawn(self._db_file, normalized)

    def pending_rows(self) -> list[dict[str, Any]]:
        return fetch_pending_quarantine_rows(self._db_file)

    def all_rows(self) -> list[dict[str, Any]]:
        return fetch_all_quarantine_rows(self._db_file)

    def get(self, notam_id: str) -> dict[str, Any] | None:
        return fetch_quarantine_row(self._db_file, str(notam_id).strip().upper())
