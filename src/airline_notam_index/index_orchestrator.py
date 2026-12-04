"""Top-level NOTAM indexing, rollback, and corridor search orchestrator."""

from __future__ import annotations

import json
import threading
from typing import Any, Iterable

from .airspace_grid_store import AirspaceGridStore
from .corridor_searcher import CorridorSearcher
from .delta_segment_builder import DeltaSegmentBuilder
from .dispatch_receipt_log import DispatchReceiptLogger, DispatchReceiptRecord
from .epoch_rollback_ctl import EpochRollbackController, RollbackExecutionReport
from .notam_parser import parse_notam_batch
from .quarantine_clearance import (
    QuarantineClearanceAdjudicator,
    QuarantineRegistry,
)
from .quarantine_clearance.contracts import ClearanceDecision
from .runtime_cfg import NotamRuntimeConfig, resolve_runtime_config
from .window_validity_eval import WindowValidityEvaluator
from .window_validity_eval.service import build_flight_query


class NotamIndexOrchestrator:
    """Coordinates NOTAM parsing, epoch publishing, rollback, corridor retrieval, and receipts."""

    def __init__(self, cfg: NotamRuntimeConfig | None = None) -> None:
        self.cfg = cfg or resolve_runtime_config()
        # Process-level gate serializing ingestion against receipt issuance so a bad bulletin
        # that is committed before a query takes its snapshot can never be missed (TRAP concurrency).
        self._gate = threading.RLock()
        self.grid_store = AirspaceGridStore(self.cfg.ledger_db)
        self.segment_builder = DeltaSegmentBuilder(altitude_band_step_m=300)
        self.rollback_ctl = EpochRollbackController(self.grid_store, self.segment_builder)
        self.window_eval = WindowValidityEvaluator(
            bucket_minutes=int(self.cfg.airspace_grid.get("bucket_minutes", 15))
        )
        self.searcher = CorridorSearcher(
            airspace_cfg=self.cfg.airspace_grid,
            ranking_cfg=self.cfg.ranking_weights,
        )
        self.quarantine_registry = QuarantineRegistry(self.cfg.ledger_db)
        self.clearance_adjudicator = QuarantineClearanceAdjudicator()
        self.receipt_log = DispatchReceiptLogger(
            db_file=self.cfg.ledger_db,
            export_dir=self.cfg.state_dir / "exports",
        )
        self._seed_initial_epoch_if_empty()

    def _seed_initial_epoch_if_empty(self) -> None:
        if self.grid_store.head_epoch() > 0:
            return
        baseline_file = self.cfg.fixtures_dir / "notam_baseline_batch.json"
        if baseline_file.is_file():
            payload = json.loads(baseline_file.read_text(encoding="utf-8"))
            self.publish_delta_batch(payload, expected_epoch=0)

    def _register_quarantine(
        self,
        batch_code: str,
        head_epoch: int,
        quarantined: Iterable[Any],
    ) -> int:
        return self.quarantine_registry.register_quarantined(
            batch_code=batch_code,
            epoch_id=head_epoch,
            quarantined=tuple(quarantined),
        )

    def publish_delta_batch(
        self,
        batch_payload: dict[str, Any],
        expected_epoch: int,
    ) -> dict[str, Any]:
        """Parse batch, isolate dirty records, commit new epoch, and refresh segment cache."""
        with self._gate:
            parsed = parse_notam_batch(
                batch_payload,
                bucket_minutes=int(self.cfg.airspace_grid.get("bucket_minutes", 15)),
                altitude_ceiling_m=int(self.cfg.airspace_grid.get("altitude_ceiling_m", 3000)),
            )

            # Quarantine registry is epoch-independent, so even an all-dirty batch is recorded
            # and remains able to hold corridors PENDING until corrected.
            self._register_quarantine(
                parsed.batch_code,
                self.grid_store.head_epoch(),
                parsed.quarantined,
            )

            if not parsed.valid_records:
                return {
                    "committed": False,
                    "reason": "ALL_RECORDS_QUARANTINED",
                    "head_epoch": self.grid_store.head_epoch(),
                    "quarantined": [q.as_dict() for q in parsed.quarantined],
                }

            meta = self.grid_store.apply_delta_publish(
                expected_epoch=expected_epoch,
                batch_code=parsed.batch_code,
                issuer=parsed.issuer,
                parsed_records=parsed.valid_records,
            )
            segment = self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=meta.epoch_id,
            )
            return {
                "committed": True,
                "epoch": meta.as_dict(),
                "segment": segment.summary_dict(),
                "quarantined": [q.as_dict() for q in parsed.quarantined],
                "quarantined_pending_count": len(parsed.quarantined),
            }

    def publish_correction_batch(
        self,
        batch_payload: dict[str, Any],
        expected_epoch: int | None = None,
    ) -> dict[str, Any]:
        """Publish late corrections that release ONLY the matching bulletins' PENDING state.

        Records still failing validation are re-quarantined and never auto-cleared. Each
        successfully corrected notam_id flips just its own registry row to CORRECTED.
        """
        with self._gate:
            head = self.grid_store.head_epoch()
            wanted_epoch = head if expected_epoch is None else expected_epoch
            parsed = parse_notam_batch(
                batch_payload,
                bucket_minutes=int(self.cfg.airspace_grid.get("bucket_minutes", 15)),
                altitude_ceiling_m=int(self.cfg.airspace_grid.get("altitude_ceiling_m", 3000)),
            )

            corrected_records = {
                rec.notam_id: rec.as_storage_dict() for rec in parsed.valid_records
            }
            corrected_ids = sorted(corrected_records)

            outcome: dict[str, Any] = {
                "committed": False,
                "correction_batch_code": parsed.batch_code,
                "released_notam_ids": [],
                "quarantined": [q.as_dict() for q in parsed.quarantined],
            }

            if not parsed.valid_records:
                self._register_quarantine(parsed.batch_code, head, parsed.quarantined)
                outcome["reason"] = "ALL_CORRECTIONS_QUARANTINED"
                outcome["head_epoch"] = head
                return outcome

            meta = self.grid_store.apply_delta_publish(
                expected_epoch=wanted_epoch,
                batch_code=parsed.batch_code,
                issuer=parsed.issuer,
                parsed_records=parsed.valid_records,
            )
            # Release only the rows this correction actually covers and that now validate.
            released = self.quarantine_registry.mark_corrected(
                notam_ids=corrected_ids,
                correction_batch_code=parsed.batch_code,
                correction_epoch_id=meta.epoch_id,
                corrected_records=corrected_records,
            )
            self._register_quarantine(parsed.batch_code, meta.epoch_id, parsed.quarantined)
            segment = self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=meta.epoch_id,
            )
            outcome.update(
                {
                    "committed": True,
                    "epoch": meta.as_dict(),
                    "segment": segment.summary_dict(),
                    "released_notam_ids": corrected_ids,
                    "released_pending_count": released,
                    "head_epoch": meta.epoch_id,
                }
            )
            return outcome

    def withdraw_correction_batch(
        self,
        correction_batch_code: str,
        expected_head_epoch: int | None = None,
        issuer: str = "ops_chief",
    ) -> dict[str, Any]:
        """Withdraw a correction batch: roll back its index delta AND restore PENDING state.

        The rollback removes the corrected NOTAM from the active snapshot, while the registry
        rows covered by that correction are re-opened to PENDING so affected corridors are held
        again on the next receipt.
        """
        with self._gate:
            report = self.execute_rollback(
                expected_head_epoch=(
                    self.grid_store.head_epoch()
                    if expected_head_epoch is None
                    else expected_head_epoch
                ),
                issuer=issuer,
                faulty_batch_code=correction_batch_code,
            )
            affected = sorted(set(report.removed_ids) | set(report.restored_ids))
            reopened = self.quarantine_registry.withdraw_corrections(affected)
            self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=report.new_epoch_id,
            )
            return {
                "rollback": report.as_dict(),
                "withdrawn_correction_batch": correction_batch_code,
                "reopened_pending_notam_ids": affected,
                "reopened_pending_count": reopened,
            }

    def execute_rollback(
        self,
        expected_head_epoch: int,
        issuer: str,
        target_epoch_id: int | None = None,
        faulty_batch_code: str | None = None,
    ) -> RollbackExecutionReport:
        """Roll back to target epoch or cancel faulty batch, creating a monotonic new epoch."""
        with self._gate:
            if faulty_batch_code:
                report = self.rollback_ctl.rollback_batch(
                    faulty_batch_code=faulty_batch_code,
                    expected_head_epoch=expected_head_epoch,
                    issuer=issuer,
                )
            elif target_epoch_id is not None:
                report = self.rollback_ctl.rollback_to_epoch(
                    target_epoch_id=target_epoch_id,
                    expected_head_epoch=expected_head_epoch,
                    issuer=issuer,
                )
            else:
                raise ValueError("Must provide either target_epoch_id or faulty_batch_code")

            # Refresh compiled inverted segment so stale epoch cache is immediately invalidated
            self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=report.new_epoch_id,
            )
            return report

    def _adjudicate(
        self,
        flight_query: Any,
        has_trusted_hits: bool,
    ) -> ClearanceDecision:
        # Snapshot PENDING rows inside the gate so any bulletin committed before this query's
        # snapshot is included in the verdict (no missed late bad bulletin).
        pending_rows = self.quarantine_registry.pending_rows()
        return self.clearance_adjudicator.adjudicate(
            query=flight_query,
            pending_rows=pending_rows,
            has_trusted_hits=has_trusted_hits,
        )

    def query_corridor_plan(
        self,
        plan_payload: dict[str, Any],
        epoch_id: int | None = None,
    ) -> DispatchReceiptRecord:
        """Evaluate one flight plan against active (or specified) epoch and persist receipt."""
        with self._gate:
            flight_query = build_flight_query(
                plan_payload,
                default_top_n=int(self.cfg.ranking_weights.get("default_top_n", 10)),
            )
            bundle = self.grid_store.load_epoch_bundle(epoch_id=epoch_id)
            if bundle is None:
                raise RuntimeError("No active NOTAM epoch available")
            segment = self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=bundle.meta.epoch_id,
            )
            window_hits = self.window_eval.evaluate_single(segment, flight_query)
            search_res = self.searcher.search_corridor(segment, flight_query, window_hits)
            clearance = self._adjudicate(flight_query, has_trusted_hits=bool(search_res.hits))
            return self.receipt_log.issue_receipt(flight_query, bundle.meta, search_res, clearance)

    def query_corridor_batch(
        self,
        plan_payloads: Iterable[dict[str, Any]],
        epoch_id: int | None = None,
    ) -> list[DispatchReceiptRecord]:
        """Run batch-invariant corridor NOTAM retrieval for multiple flight plans."""
        with self._gate:
            bundle = self.grid_store.load_epoch_bundle(epoch_id=epoch_id)
            if bundle is None:
                raise RuntimeError("No active NOTAM epoch available")
            segment = self.rollback_ctl.active_segment(
                config_fingerprint=self.cfg.fingerprint(),
                epoch_id=bundle.meta.epoch_id,
            )
            default_top_n = int(self.cfg.ranking_weights.get("default_top_n", 10))
            queries = [build_flight_query(p, default_top_n=default_top_n) for p in plan_payloads]
            batch_eval = self.window_eval.evaluate_batch(segment, queries)

            receipts: list[DispatchReceiptRecord] = []
            for q in queries:
                win_hits = batch_eval.matches_by_plan_id[q.flight_plan_id]
                res = self.searcher.search_corridor(segment, q, win_hits)
                clearance = self._adjudicate(q, has_trusted_hits=bool(res.hits))
                receipts.append(
                    self.receipt_log.issue_receipt(q, bundle.meta, res, clearance)
                )
            return receipts

    def health_summary(self) -> dict[str, Any]:
        integrity = self.rollback_ctl.verify_history_integrity()
        return {
            "service": "airline_notam_index",
            "sqlite_journal_mode": self.grid_store.wal_mode(),
            "head_epoch": self.grid_store.head_epoch(),
            "config_fingerprint": self.cfg.fingerprint(),
            "integrity": integrity.as_dict(),
            "segment_cache": self.segment_builder.telemetry().as_dict(),
            "quarantine_pending": len(self.quarantine_registry.pending_rows()),
            "quarantine_total": len(self.quarantine_registry.all_rows()),
        }
