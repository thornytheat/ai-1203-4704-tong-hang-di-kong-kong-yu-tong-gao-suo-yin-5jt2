"""Unit tests for M8 quarantine evidence extraction and evidence-based clearance adjudication."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from airline_notam_index.quarantine_clearance import (
    CLEAR_INSUFFICIENT_DATA,
    CLEAR_NO_RESTRICTION,
    CLEAR_PENDING_VERIFICATION,
    EVIDENCE_MISSING,
    EVIDENCE_SUSPECT,
    EVIDENCE_TRUSTED,
    QuarantineClearanceAdjudicator,
    QuarantineRegistry,
    extract_quarantine_evidence,
)
from airline_notam_index.notam_parser import parse_single_notam
from airline_notam_index.window_validity_eval.service import build_flight_query


def _query(
    plan_id: str = "FP-T",
    grids=("G31N-121E-L01",),
    alt=(300, 600),
    window=("2026-12-04T02:00:00Z", "2026-12-04T03:00:00Z"),
):
    return build_flight_query(
        {
            "flight_plan_id": plan_id,
            "dispatcher": "DSP-T",
            "corridor_grids": list(grids),
            "cruise_min_m": alt[0],
            "cruise_max_m": alt[1],
            "window_start": window[0],
            "window_end": window[1],
            "keywords": "禁飞",
        }
    )


class TestQuarantineEvidenceExtraction(unittest.TestCase):
    def test_inverted_time_keeps_trusted_spatial_and_altitude(self) -> None:
        """A time-inverted bulletin still yields TRUSTED grid and altitude, only time is suspect."""
        raw = {
            "notam_id": "A3001-BADTIME",
            "action": "UPSERT",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 900,
            "effective_at": "2026-12-04T06:00:00Z",
            "expiry_at": "2026-12-04T04:00:00Z",
            "restriction_type": "PROHIBITED",
            "summary": "时间倒挂",
        }
        _, bad = parse_single_notam(raw)
        assert bad is not None
        ev = extract_quarantine_evidence(bad.raw_notam_id, bad.reason_codes, bad.raw_record)
        self.assertEqual(ev.spatial.trust, EVIDENCE_TRUSTED)
        self.assertEqual(ev.altitude.trust, EVIDENCE_TRUSTED)
        self.assertEqual(ev.temporal.trust, EVIDENCE_SUSPECT)
        self.assertEqual(ev.restriction.trust, EVIDENCE_TRUSTED)

    def test_inverted_altitude_marks_only_altitude_suspect(self) -> None:
        raw = {
            "notam_id": "A3002-BADALT",
            "action": "UPSERT",
            "grid_cells": ["G31N-121E-L02"],
            "lower_m": 900,
            "upper_m": 300,
            "effective_at": "2026-12-04T00:00:00Z",
            "expiry_at": "2026-12-04T08:00:00Z",
            "restriction_type": "RESTRICTED",
            "summary": "高度倒挂",
        }
        _, bad = parse_single_notam(raw)
        assert bad is not None
        ev = extract_quarantine_evidence(bad.raw_notam_id, bad.reason_codes, bad.raw_record)
        self.assertEqual(ev.spatial.trust, EVIDENCE_TRUSTED)
        self.assertEqual(ev.altitude.trust, EVIDENCE_SUSPECT)
        self.assertEqual(ev.temporal.trust, EVIDENCE_TRUSTED)

    def test_missing_grid_and_time_become_missing_evidence(self) -> None:
        raw = {
            "notam_id": "A3003-NOGRID",
            "action": "UPSERT",
            "grid_cells": [],
            "lower_m": 0,
            "upper_m": 500,
            "effective_at": "2026-12-04T00:00:00Z",
            "expiry_at": "",
            "restriction_type": "ADVISORY",
            "summary": "缺网格缺时间",
        }
        _, bad = parse_single_notam(raw)
        assert bad is not None
        ev = extract_quarantine_evidence(bad.raw_notam_id, bad.reason_codes, bad.raw_record)
        self.assertEqual(ev.spatial.trust, EVIDENCE_MISSING)
        self.assertEqual(ev.temporal.trust, EVIDENCE_MISSING)
        self.assertEqual(ev.altitude.trust, EVIDENCE_TRUSTED)


class TestClearanceAdjudication(unittest.TestCase):
    def setUp(self) -> None:
        self.adjudicator = QuarantineClearanceAdjudicator()
        self.query_r1 = _query(grids=("G31N-121E-L01", "G31N-121E-L02"))

    def _row(self, notam_id: str, reason_codes, raw: dict) -> dict:
        ev = extract_quarantine_evidence(notam_id, reason_codes, raw)
        return {
            "notam_id": notam_id,
            "status": "PENDING",
            "reason_codes": list(reason_codes),
            "raw_record": raw,
            "evidence": ev.as_dict(),
        }

    def test_trusted_spatial_link_with_unknown_time_holds_pending(self) -> None:
        """Trusted grid+altitude overlap but suspect time cannot be ruled out -> PENDING."""
        raw = {
            "notam_id": "A3001-BADTIME",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 900,
            "effective_at": "2026-12-04T06:00:00Z",
            "expiry_at": "2026-12-04T04:00:00Z",
            "restriction_type": "PROHIBITED",
        }
        rows = [self._row("A3001-BADTIME", ["EMPTY_OR_INVERTED_WINDOW:x"], raw)]
        decision = self.adjudicator.adjudicate(self.query_r1, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_PENDING_VERIFICATION)
        self.assertEqual(decision.blocking_notam_ids, ("A3001-BADTIME",))
        codes = {c for r in decision.reasons for c in r.reason_codes}
        self.assertIn("QUARANTINE_SPATIAL_OVERLAP", codes)
        self.assertIn("QUARANTINE_TIME_UNKNOWN", codes)
        self.assertIn("QUARANTINE_ALTITUDE_OVERLAP", codes)

    def test_trusted_spatial_link_with_unknown_altitude_holds_pending(self) -> None:
        raw = {
            "notam_id": "A3002-BADALT",
            "grid_cells": ["G31N-121E-L02"],
            "lower_m": 900,
            "upper_m": 300,
            "effective_at": "2026-12-04T00:00:00Z",
            "expiry_at": "2026-12-04T08:00:00Z",
            "restriction_type": "RESTRICTED",
        }
        rows = [self._row("A3002-BADALT", ["INVALID_ALTITUDE_BAND:900..300"], raw)]
        decision = self.adjudicator.adjudicate(self.query_r1, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_PENDING_VERIFICATION)
        codes = {c for r in decision.reasons for c in r.reason_codes}
        self.assertIn("QUARANTINE_ALTITUDE_UNKNOWN", codes)

    def test_spatially_disjoint_bulletin_does_not_ground_unrelated_flight(self) -> None:
        """A PENDING bulletin whose trusted grids do not touch the corridor cannot block it."""
        raw = {
            "notam_id": "A3001-BADTIME",
            "grid_cells": ["G31N-121E-L02"],
            "lower_m": 0,
            "upper_m": 900,
            "effective_at": "2026-12-04T06:00:00Z",
            "expiry_at": "2026-12-04T04:00:00Z",
            "restriction_type": "PROHIBITED",
        }
        disjoint_query = _query(plan_id="FP-FAR", grids=("G30N-120E-L02",))
        rows = [self._row("A3001-BADTIME", ["EMPTY_OR_INVERTED_WINDOW:x"], raw)]
        decision = self.adjudicator.adjudicate(disjoint_query, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_NO_RESTRICTION)
        self.assertEqual(decision.blocking_notam_ids, ())

    def test_no_trusted_spatial_link_returns_insufficient_data_not_clear(self) -> None:
        """A grid-less quarantined bulletin can't be attributed -> INSUFFICIENT_DATA, not clean clear."""
        raw = {
            "notam_id": "A3003-NOGRID",
            "grid_cells": [],
            "lower_m": 0,
            "upper_m": 500,
            "effective_at": "2026-12-04T00:00:00Z",
            "expiry_at": "2026-12-04T08:00:00Z",
            "restriction_type": "ADVISORY",
        }
        rows = [self._row("A3003-NOGRID", ["MISSING_GRID_CELLS"], raw)]
        decision = self.adjudicator.adjudicate(self.query_r1, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_INSUFFICIENT_DATA)
        codes = {c for r in decision.reasons for c in r.reason_codes}
        self.assertIn("QUARANTINE_NO_TRUSTED_SPATIAL_LINK", codes)

    def test_blocking_takes_precedence_over_insufficient_data(self) -> None:
        """When one bulletin blocks and another is unattributable, the blocking verdict wins."""
        blocking_raw = {
            "notam_id": "A3001-BADTIME",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 900,
            "effective_at": "2026-12-04T06:00:00Z",
            "expiry_at": "2026-12-04T04:00:00Z",
            "restriction_type": "PROHIBITED",
        }
        nogrid_raw = {
            "notam_id": "A3003-NOGRID",
            "grid_cells": [],
            "lower_m": 0,
            "upper_m": 500,
            "effective_at": "2026-12-04T00:00:00Z",
            "expiry_at": "2026-12-04T08:00:00Z",
            "restriction_type": "ADVISORY",
        }
        rows = [
            self._row("A3001-BADTIME", ["EMPTY_OR_INVERTED_WINDOW:x"], blocking_raw),
            self._row("A3003-NOGRID", ["MISSING_GRID_CELLS"], nogrid_raw),
        ]
        decision = self.adjudicator.adjudicate(self.query_r1, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_PENDING_VERIFICATION)
        self.assertEqual(decision.blocking_notam_ids, ("A3001-BADTIME",))

    def test_no_pending_rows_with_no_hits_is_clean_no_restriction(self) -> None:
        decision = self.adjudicator.adjudicate(self.query_r1, [], has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_NO_RESTRICTION)
        self.assertEqual(decision.status_code, CLEAR_NO_RESTRICTION)

    def test_trusted_but_disjoint_altitude_does_not_block(self) -> None:
        """A TRUSTED altitude band that does not intersect the cruise band clears on altitude."""
        raw = {
            "notam_id": "A7004-HIGH",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 1500,
            "upper_m": 2000,
            "effective_at": "2026-12-04T00:00:00Z",
            "expiry_at": "2026-12-04T08:00:00Z",
            "restriction_type": "RESTRICTED",
        }
        rows = [self._row("A7004-HIGH", [], raw)]
        decision = self.adjudicator.adjudicate(self.query_r1, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_NO_RESTRICTION)
        self.assertEqual(decision.blocking_notam_ids, ())
        codes = {c for r in decision.reasons for c in r.reason_codes}
        self.assertIn("QUARANTINE_SPATIAL_OVERLAP", codes)
        self.assertNotIn("QUARANTINE_ALTITUDE_UNKNOWN", codes)

    def test_trusted_but_disjoint_time_window_does_not_block(self) -> None:
        """A TRUSTED time window disjoint from the flight window clears on time (half-open)."""
        raw = {
            "notam_id": "A7005-OTHERTIME",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 900,
            "effective_at": "2026-12-04T09:00:00Z",
            "expiry_at": "2026-12-04T11:00:00Z",
            "restriction_type": "PROHIBITED",
        }
        rows = [self._row("A7005-OTHERTIME", [], raw)]
        decision = self.adjudicator.adjudicate(self.query_r1, rows, has_trusted_hits=False)
        self.assertEqual(decision.verdict, CLEAR_NO_RESTRICTION)
        self.assertEqual(decision.blocking_notam_ids, ())
        codes = {c for r in decision.reasons for c in r.reason_codes}
        self.assertNotIn("QUARANTINE_TIME_UNKNOWN", codes)


class TestQuarantineRegistryLifecycle(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.registry = QuarantineRegistry(Path(self._tmp.name) / "q.db")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _quarantined(self, notam_id: str):
        raw = {
            "notam_id": notam_id,
            "action": "UPSERT",
            "grid_cells": ["G31N-121E-L01"],
            "lower_m": 0,
            "upper_m": 900,
            "effective_at": "2026-12-04T06:00:00Z",
            "expiry_at": "2026-12-04T04:00:00Z",
            "restriction_type": "PROHIBITED",
            "summary": "时间倒挂",
        }
        _, bad = parse_single_notam(raw)
        assert bad is not None
        return bad

    def test_register_then_correct_only_target_then_withdraw_restores_pending(self) -> None:
        b1 = self._quarantined("A3001-BADTIME")
        b2 = self._quarantined("A3002-BADALT")
        self.registry.register_quarantined("BATCH-Q-001", 1, [b1, b2])
        self.assertEqual(len(self.registry.pending_rows()), 2)

        # Correct only the first bulletin -> just its PENDING state is released.
        released = self.registry.mark_corrected(
            ["A3001-BADTIME"], "BATCH-CORR-Q1", 2, {"A3001-BADTIME": {"notam_id": "A3001-BADTIME"}}
        )
        self.assertEqual(released, 1)
        pending_ids = {r["notam_id"] for r in self.registry.pending_rows()}
        self.assertEqual(pending_ids, {"A3002-BADALT"})
        corrected_row = self.registry.get("A3001-BADTIME")
        assert corrected_row is not None
        self.assertEqual(corrected_row["status"], "CORRECTED")
        self.assertEqual(corrected_row["correction_batch_code"], "BATCH-CORR-Q1")

        # Withdraw the correction -> the matching row returns to PENDING.
        reopened = self.registry.withdraw_corrections(["A3001-BADTIME"])
        self.assertEqual(reopened, 1)
        self.assertEqual(
            {r["notam_id"] for r in self.registry.pending_rows()},
            {"A3001-BADTIME", "A3002-BADALT"},
        )
        self.assertTrue(self.registry.get("A3001-BADTIME")["correction_withdrawn"])

    def test_correct_unknown_id_is_noop_and_withdraw_without_corrected_is_noop(self) -> None:
        b1 = self._quarantined("A3001-BADTIME")
        self.registry.register_quarantined("BATCH-Q-001", 1, [b1])
        self.assertEqual(
            self.registry.mark_corrected(["A9999-GHOST"], "B-X", 9, {}), 0
        )
        # Withdraw only affects CORRECTED rows; a still-PENDING id is untouched.
        self.assertEqual(self.registry.withdraw_corrections(["A3001-BADTIME"]), 0)
        self.assertEqual(len(self.registry.pending_rows()), 1)

    def test_registry_persists_across_reopen(self) -> None:
        b1 = self._quarantined("A3001-BADTIME")
        db = Path(self._tmp.name) / "q.db"
        QuarantineRegistry(db).register_quarantined("BATCH-Q-001", 1, [b1])
        reopened = QuarantineRegistry(db)
        self.assertEqual(len(reopened.pending_rows()), 1)
        self.assertEqual(reopened.pending_rows()[0]["evidence"]["spatial"]["trust"], EVIDENCE_TRUSTED)


if __name__ == "__main__":
    unittest.main()
