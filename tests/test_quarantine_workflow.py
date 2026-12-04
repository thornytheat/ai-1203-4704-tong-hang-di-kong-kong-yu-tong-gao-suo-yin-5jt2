"""End-to-end tests for M8 evidence-based clearance, correction/withdraw lifecycle, and concurrency."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from airline_notam_index.index_orchestrator import NotamIndexOrchestrator
from airline_notam_index.quarantine_clearance import (
    CLEAR_INSUFFICIENT_DATA,
    CLEAR_NO_RESTRICTION,
    CLEAR_PENDING_VERIFICATION,
)
from airline_notam_index.runtime_cfg import resolve_runtime_config


class TestQuarantineClearanceWorkflow(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name) / "state"
        self.db_file = self.state_dir / "ledger.db"
        self.cfg = resolve_runtime_config(state_dir=self.state_dir, ledger_db=self.db_file)
        self.orch = NotamIndexOrchestrator(self.cfg)
        fixture = json.loads(
            (self.cfg.fixtures_dir / "quarantine_clearance_cases.json").read_text(encoding="utf-8")
        )
        self.bad_batch = fixture["bad_batch"]
        self.no_grid_batch = fixture["no_grid_bad_batch"]
        self.correction_batch = fixture["correction_batch"]
        self.r1, self.r2, self.r3 = fixture["routes"]
        # Baseline NOTAMs are dated 2026-12-03; these routes fly 2026-12-04, so no baseline hits.
        self.initial_epoch = self.orch.grid_store.head_epoch()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _verdict(self, plan: dict) -> str:
        return self.orch.query_corridor_plan(plan).clearance_verdict

    def test_all_dirty_batch_is_registered_and_blocks_without_epoch_advance(self) -> None:
        """An all-quarantined batch commits no epoch but still holds affected corridors PENDING."""
        head_before = self.orch.grid_store.head_epoch()
        outcome = self.orch.publish_delta_batch(self.bad_batch, expected_epoch=head_before)
        self.assertFalse(outcome["committed"])
        self.assertEqual(outcome["reason"], "ALL_RECORDS_QUARANTINED")
        # No new index epoch was written.
        self.assertEqual(self.orch.grid_store.head_epoch(), head_before)
        # But both bad bulletins are now PENDING in the registry.
        pending = {r["notam_id"] for r in self.orch.quarantine_registry.pending_rows()}
        self.assertEqual(pending, {"A3001-BADTIME", "A3002-BADALT"})

        r1 = self.orch.query_corridor_plan(self.r1)
        self.assertEqual(r1.clearance_verdict, CLEAR_PENDING_VERIFICATION)
        self.assertEqual(
            r1.clearance["blocking_notam_ids"], ["A3001-BADTIME", "A3002-BADALT"]
        )
        self.assertTrue(r1.clearance["rationale"])

    def test_two_corridors_with_same_bad_batch_partial_evidence_verdict(self) -> None:
        """Same bad batch: overlapping corridor held PENDING, disjoint corridor signed clear."""
        self.orch.publish_delta_batch(self.bad_batch, expected_epoch=self.initial_epoch)

        r1 = self.orch.query_corridor_plan(self.r1)
        r2 = self.orch.query_corridor_plan(self.r2)
        self.assertEqual(r1.clearance_verdict, CLEAR_PENDING_VERIFICATION)
        # The disjoint corridor must NOT be blanket-grounded: trusted grids prove separation.
        self.assertEqual(r2.clearance_verdict, CLEAR_NO_RESTRICTION)
        self.assertEqual(r2.clearance["blocking_notam_ids"], [])

    def test_gridless_bulletin_yields_insufficient_data_distinct_from_clear(self) -> None:
        """Receipt distinguishes clean no-restriction from unattributable insufficient data."""
        # Clean corridor before any grid-less bulletin exists.
        self.assertEqual(self._verdict(self.r3), CLEAR_NO_RESTRICTION)

        self.orch.publish_delta_batch(self.no_grid_batch, expected_epoch=self.initial_epoch)
        r3 = self.orch.query_corridor_plan(self.r3)
        self.assertEqual(r3.clearance_verdict, CLEAR_INSUFFICIENT_DATA)
        self.assertEqual(r3.status_code, "EMPTY_RESULT")
        self.assertNotEqual(r3.clearance_verdict, CLEAR_NO_RESTRICTION)

    def test_correction_releases_only_matching_pending_and_clearance_recomputes(self) -> None:
        """Late correction flips just its bulletin rows; corridor becomes clear/restriction-confirmed."""
        self.orch.publish_delta_batch(self.bad_batch, expected_epoch=self.initial_epoch)
        head = self.orch.grid_store.head_epoch()

        correction = self.orch.publish_correction_batch(self.correction_batch, expected_epoch=head)
        self.assertTrue(correction["committed"])
        self.assertEqual(
            sorted(correction["released_notam_ids"]),
            ["A3001-BADTIME", "A3002-BADALT"],
        )
        self.assertEqual(correction["released_pending_count"], 2)
        # Registry rows are CORRECTED and no longer PENDING.
        self.assertEqual(self.orch.quarantine_registry.pending_rows(), [])
        for nid in ("A3001-BADTIME", "A3002-BADALT"):
            self.assertEqual(self.orch.quarantine_registry.get(nid)["status"], "CORRECTED")

        # Corrected NOTAMs are now trusted index hits on the overlapping corridor.
        r1 = self.orch.query_corridor_plan(self.r1)
        hit_ids = {h["notam_id"] for h in r1.hits}
        self.assertIn("A3001-BADTIME", hit_ids)
        self.assertIn("A3002-BADALT", hit_ids)
        self.assertNotEqual(r1.clearance_verdict, CLEAR_PENDING_VERIFICATION)

        # Disjoint corridor stays clean.
        self.assertEqual(self._verdict(self.r2), CLEAR_NO_RESTRICTION)

    def test_withdraw_correction_restores_pending_and_reblocks_corridor(self) -> None:
        """Withdrawing the correction rolls back the index delta AND reopens PENDING state."""
        self.orch.publish_delta_batch(self.bad_batch, expected_epoch=self.initial_epoch)
        head_after_bad = self.orch.grid_store.head_epoch()
        correction = self.orch.publish_correction_batch(
            self.correction_batch, expected_epoch=head_after_bad
        )
        corrected_epoch = correction["epoch"]["epoch_id"]
        self.assertEqual(self.orch.quarantine_registry.pending_rows(), [])

        withdraw = self.orch.withdraw_correction_batch(
            "BATCH-CORR-Q1",
            expected_head_epoch=corrected_epoch,
        )
        self.assertEqual(
            sorted(withdraw["reopened_pending_notam_ids"]),
            ["A3001-BADTIME", "A3002-BADALT"],
        )
        self.assertEqual(withdraw["reopened_pending_count"], 2)

        # PENDING is restored: the overlapping corridor is held again on the new receipt.
        r1 = self.orch.query_corridor_plan(self.r1)
        self.assertEqual(r1.clearance_verdict, CLEAR_PENDING_VERIFICATION)
        self.assertEqual(
            r1.clearance["blocking_notam_ids"], ["A3001-BADTIME", "A3002-BADALT"]
        )
        # Corrected NOTAMs are gone from the active index again.
        self.assertEqual(
            {h["notam_id"] for h in r1.hits} & {"A3001-BADTIME", "A3002-BADALT"}, set()
        )
        for nid in ("A3001-BADTIME", "A3002-BADALT"):
            row = self.orch.quarantine_registry.get(nid)
            self.assertEqual(row["status"], "PENDING")
            self.assertTrue(row["correction_withdrawn"])

        # Disjoint corridor returns to clean.
        self.assertEqual(self._verdict(self.r2), CLEAR_NO_RESTRICTION)

    def test_receipt_persists_clearance_detail_and_survives_reopen(self) -> None:
        self.orch.publish_delta_batch(self.bad_batch, expected_epoch=self.initial_epoch)
        r1 = self.orch.query_corridor_plan(self.r1)
        restarted = NotamIndexOrchestrator(self.cfg)
        loaded = restarted.receipt_log.load_receipt(r1.receipt_id)
        assert loaded is not None
        self.assertEqual(loaded.clearance_verdict, CLEAR_PENDING_VERIFICATION)
        self.assertEqual(
            loaded.clearance["blocking_notam_ids"], ["A3001-BADTIME", "A3002-BADALT"]
        )
        self.assertTrue(loaded.clearance["rationale"])


class TestConcurrentIngestAndQuery(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self._tmp.name) / "state"
        self.db_file = self.state_dir / "ledger.db"
        self.cfg = resolve_runtime_config(state_dir=self.state_dir, ledger_db=self.db_file)
        self.orch = NotamIndexOrchestrator(self.cfg)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _bad_payload(self, idx: int) -> dict:
        return {
            "batch_code": f"BATCH-CONC-{idx:03d}",
            "issuer": "concurrency",
            "records": [
                {
                    "notam_id": f"A5{idx:03d}-CONC",
                    "action": "UPSERT",
                    "grid_cells": ["G31N-121E-L01"],
                    "lower_m": 0,
                    "upper_m": 900,
                    "effective_at": "2026-12-04T06:00:00Z",
                    "expiry_at": "2026-12-04T04:00:00Z",
                    "restriction_type": "PROHIBITED",
                    "summary": f"并发时间倒挂坏报文 {idx}",
                }
            ],
        }

    def _plan(self) -> dict:
        return {
            "flight_plan_id": "FP-CONC",
            "dispatcher": "DSP-CONC",
            "corridor_grids": ["G31N-121E-L01"],
            "cruise_min_m": 300,
            "cruise_max_m": 600,
            "window_start": "2026-12-04T02:00:00Z",
            "window_end": "2026-12-04T03:00:00Z",
            "keywords": "禁飞",
        }

    def test_concurrent_bad_ingest_and_query_never_issues_clearance(self) -> None:
        """Interleaved all-dirty publishes and queries: every committed bad bulletin is caught."""
        thread_count = 8
        per_thread = 10
        start = threading.Barrier(thread_count)
        errors: list[Exception] = []
        receipts: list[str] = []
        receipts_lock = threading.Lock()

        def worker(worker_id: int) -> None:
            try:
                start.wait()
                for j in range(per_thread):
                    idx = worker_id * per_thread + j
                    outcome = self.orch.publish_delta_batch(
                        self._bad_payload(idx),
                        expected_epoch=self.orch.grid_store.head_epoch(),
                    )
                    # All-dirty batches never advance the epoch, so no stale-write conflict occurs.
                    assert not outcome["committed"], outcome
                    receipt = self.orch.query_corridor_plan(self._plan())
                    with receipts_lock:
                        receipts.append(receipt.clearance_verdict)
            except Exception as exc:  # pragma: no cover - surfaced as test failure
                with receipts_lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(thread_count)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        # Every one of the thread_count*per_thread bad bulletins reached the registry.
        self.assertEqual(
            len(self.orch.quarantine_registry.pending_rows()),
            thread_count * per_thread,
        )
        # No receipt issued during the race ever signed a clean no-restriction on this corridor.
        self.assertEqual(receipts.count(CLEAR_NO_RESTRICTION), 0)
        self.assertTrue(receipts)
        self.assertTrue(all(v == CLEAR_PENDING_VERIFICATION for v in receipts))

    def test_query_after_ingest_commit_catches_even_without_epoch_advance(self) -> None:
        """Deterministic guard: a bad bulletin committed just before query is not missed."""
        plan = self._plan()
        self.assertEqual(
            self.orch.query_corridor_plan(plan).clearance_verdict, CLEAR_NO_RESTRICTION
        )
        self.orch.publish_delta_batch(self._bad_payload(1), expected_epoch=self.orch.grid_store.head_epoch())
        self.assertEqual(
            self.orch.query_corridor_plan(plan).clearance_verdict, CLEAR_PENDING_VERIFICATION
        )


if __name__ == "__main__":
    unittest.main()
