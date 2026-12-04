"""Evidence extraction for quarantined NOTAMs and evidence-based dispatch clearance adjudication.

A quarantined bulletin failed full validation, but it may still carry trustworthy
fragments (a valid grid list, a valid altitude band, or a parseable time window).
Rather than blanket-grounding every nearby flight (which stalls unrelated traffic)
or blindly signing "no restriction" (which would miss a real alert), the adjudicator
uses only the evidence actually in hand per dimension:

* a dimension with TRUSTED overlap is a positive signal;
* a SUSPECT/MISSING dimension is treated as "unknown" and never treated as clear;
* a corridor is held PENDING only when the bulletin has a TRUSTED spatial link to it
  and every other dimension is either a TRUSTED overlap or unknown.

If the bulletin cannot even be spatially linked from trustworthy evidence, it cannot
be attributed to the corridor, so the corridor is not blocked by it but the bulletin
is still reported as INSUFFICIENT_DATA instead of a clean "no restriction".
"""

from __future__ import annotations

from typing import Any, Iterable, Sequence

from ..notam_parser.service import (
    GRID_CODE_PATTERN,
    parse_utc_timestamp_seconds,
)
from ..window_validity_eval.contracts import FlightCorridorQuery
from ..window_validity_eval.service import evaluate_altitude_overlap, evaluate_half_open_overlap
from .contracts import (
    CLEAR_INSUFFICIENT_DATA,
    CLEAR_NO_RESTRICTION,
    CLEAR_PENDING_VERIFICATION,
    EVIDENCE_MISSING,
    EVIDENCE_SUSPECT,
    EVIDENCE_TRUSTED,
    ClearanceDecision,
    DimensionEvidence,
    PendingClearanceReason,
    QuarantineEvidence,
    REASON_ALTITUDE_OVERLAP,
    REASON_ALTITUDE_UNKNOWN,
    REASON_NO_TRUSTED_SPATIAL_LINK,
    REASON_SPATIAL_OVERLAP,
    REASON_TIME_OVERLAP,
    REASON_TIME_UNKNOWN,
)

_VALID_RESTRICTIONS = frozenset(
    {"PROHIBITED", "RESTRICTED", "DRONE_SWARM", "HELI_CORRIDOR", "WEATHER_SHEAR", "ADVISORY"}
)
_ALTITUDE_CEILING_M = 3000


def _spatial_evidence(raw: dict[str, Any], reason_codes: Sequence[str]) -> DimensionEvidence:
    raw_grids = raw.get("grid_cells")
    if not isinstance(raw_grids, list) or not raw_grids:
        return DimensionEvidence(EVIDENCE_MISSING, "no grid cells provided", ())
    valid: list[str] = []
    malformed: list[str] = []
    for cell in raw_grids:
        code = str(cell).strip().upper()
        if GRID_CODE_PATTERN.match(code):
            if code not in valid:
                valid.append(code)
        else:
            malformed.append(code)
    if not valid:
        return DimensionEvidence(EVIDENCE_MISSING, "all grid codes malformed", tuple(malformed))
    if malformed:
        return DimensionEvidence(
            EVIDENCE_TRUSTED,
            "partial grid list usable; some codes malformed",
            tuple(valid),
        )
    if any("MISSING_GRID_CELLS" in c for c in reason_codes):
        # Defensive: parser flagged grids but we still recovered valid codes.
        return DimensionEvidence(EVIDENCE_TRUSTED, "recovered valid grid codes", tuple(valid))
    return DimensionEvidence(EVIDENCE_TRUSTED, "valid grid cells", tuple(valid))


def _altitude_evidence(raw: dict[str, Any]) -> DimensionEvidence:
    try:
        lower_m = int(raw["lower_m"])
        upper_m = int(raw["upper_m"])
    except (KeyError, TypeError, ValueError):
        return DimensionEvidence(EVIDENCE_MISSING, "altitude band unparseable", None)
    if lower_m < 0 or upper_m <= lower_m or upper_m > _ALTITUDE_CEILING_M:
        return DimensionEvidence(
            EVIDENCE_SUSPECT,
            f"inverted or out-of-range altitude band {lower_m}..{upper_m}",
            (lower_m, upper_m),
        )
    return DimensionEvidence(EVIDENCE_TRUSTED, "valid altitude band", (lower_m, upper_m))


def _temporal_evidence(raw: dict[str, Any]) -> DimensionEvidence:
    start_s = end_s = None
    try:
        start_s, _ = parse_utc_timestamp_seconds(str(raw.get("effective_at", "")))
        end_s, _ = parse_utc_timestamp_seconds(str(raw.get("expiry_at", "")))
    except ValueError:
        return DimensionEvidence(EVIDENCE_MISSING, "time window unparseable or naive", None)
    if end_s <= start_s:
        return DimensionEvidence(
            EVIDENCE_SUSPECT,
            "inverted/empty effective window",
            (start_s, end_s),
        )
    return DimensionEvidence(EVIDENCE_TRUSTED, "valid half-open time window", (start_s, end_s))


def _restriction_evidence(raw: dict[str, Any]) -> DimensionEvidence:
    restriction = str(raw.get("restriction_type", "")).strip().upper()
    if restriction in _VALID_RESTRICTIONS:
        return DimensionEvidence(EVIDENCE_TRUSTED, "known restriction type", restriction)
    return DimensionEvidence(EVIDENCE_MISSING, "unknown or missing restriction type", restriction)


def extract_quarantine_evidence(
    notam_id: str,
    reason_codes: Sequence[str],
    raw_record: dict[str, Any],
) -> QuarantineEvidence:
    """Recover per-dimension trustworthy evidence from a quarantined bulletin's raw payload."""
    raw = raw_record if isinstance(raw_record, dict) else {}
    return QuarantineEvidence(
        notam_id=notam_id,
        reason_codes=tuple(reason_codes),
        spatial=_spatial_evidence(raw, reason_codes),
        altitude=_altitude_evidence(raw),
        temporal=_temporal_evidence(raw),
        restriction=_restriction_evidence(raw),
    )


def _adjudicate_one(
    evidence: QuarantineEvidence,
    query: FlightCorridorQuery,
) -> PendingClearanceReason:
    """Decide whether one PENDING bulletin blocks this corridor from the evidence in hand."""
    reasons: list[str] = []

    # Spatial link is the gate: without a TRUSTED grid overlap the bulletin cannot be
    # attributed to this corridor, so it must not ground the flight.
    if evidence.spatial.trust != EVIDENCE_TRUSTED:
        reasons.append(REASON_NO_TRUSTED_SPATIAL_LINK)
        return PendingClearanceReason(
            notam_id=evidence.notam_id,
            blocking=False,
            reason_codes=tuple(reasons),
            evidence=evidence.as_dict(),
        )

    trusted_grids = set(evidence.spatial.value or ())
    spatial_overlap = bool(trusted_grids & set(query.corridor_grids))
    if not spatial_overlap:
        # Trustworthy grids exist but none touch this corridor -> not relevant to it.
        return PendingClearanceReason(
            notam_id=evidence.notam_id,
            blocking=False,
            reason_codes=("QUARANTINE_SPATIAL_DISJOINT",),
            evidence=evidence.as_dict(),
        )
    reasons.append(REASON_SPATIAL_OVERLAP)

    # Altitude: TRUSTED overlap blocks; unknown (missing/suspect) cannot be ruled out.
    altitude_blocks = False
    if evidence.altitude.trust == EVIDENCE_TRUSTED:
        n_low, n_high = evidence.altitude.value
        overlap_m, _ratio = evaluate_altitude_overlap(
            query.cruise_min_m, query.cruise_max_m, int(n_low), int(n_high)
        )
        if overlap_m > 0:
            altitude_blocks = True
            reasons.append(REASON_ALTITUDE_OVERLAP)
    else:
        altitude_blocks = True
        reasons.append(REASON_ALTITUDE_UNKNOWN)

    # Time: TRUSTED overlap blocks; unknown (missing/suspect) cannot be ruled out.
    time_blocks = False
    if evidence.temporal.trust == EVIDENCE_TRUSTED:
        n_start, n_end = evidence.temporal.value
        if evaluate_half_open_overlap(
            query.window_start_s, query.window_end_s, int(n_start), int(n_end)
        ) > 0:
            time_blocks = True
            reasons.append(REASON_TIME_OVERLAP)
    else:
        time_blocks = True
        reasons.append(REASON_TIME_UNKNOWN)

    blocking = bool(spatial_overlap and altitude_blocks and time_blocks)
    return PendingClearanceReason(
        notam_id=evidence.notam_id,
        blocking=blocking,
        reason_codes=tuple(reasons),
        evidence=evidence.as_dict(),
    )


class QuarantineClearanceAdjudicator:
    """Adjudicates dispatch clearance from active quarantine evidence per corridor."""

    def adjudicate(
        self,
        query: FlightCorridorQuery,
        pending_rows: Iterable[dict[str, Any]],
        has_trusted_hits: bool,
    ) -> ClearanceDecision:
        """Produce the evidence-based clearance verdict for one flight corridor query.

        ``pending_rows`` are registry rows whose status is PENDING (corrected/withdrawn
        bulletins no longer appear here). ``has_trusted_hits`` indicates whether the
        validated index already returned confirmed restriction hits for this corridor.
        """
        reasons: list[PendingClearanceReason] = []
        blocking_ids: list[str] = []
        unattributed_pending = 0

        for row in pending_rows:
            evidence_dict = row.get("evidence") or {}
            evidence = self._evidence_from_row(str(row.get("notam_id", "")), evidence_dict, row)
            reason = _adjudicate_one(evidence, query)
            reasons.append(reason)
            if reason.blocking:
                blocking_ids.append(reason.notam_id)
            elif REASON_NO_TRUSTED_SPATIAL_LINK in reason.reason_codes:
                unattributed_pending += 1

        if blocking_ids:
            return ClearanceDecision(
                verdict=CLEAR_PENDING_VERIFICATION,
                status_code=CLEAR_PENDING_VERIFICATION,
                blocking_notam_ids=tuple(sorted(blocking_ids)),
                reasons=tuple(reasons),
                rationale=(
                    "Trusted evidence links PENDING quarantined bulletin(s) to this corridor "
                    "and no dimension can be ruled out; hold dispatch until corrected."
                ),
            )

        # No bulletin blocks this corridor. Still distinguish a clean "no restriction"
        # from "we cannot fully attest" because some PENDING bulletin lacked even a
        # trustworthy spatial anchor (its reach is unknown).
        if unattributed_pending > 0:
            return ClearanceDecision(
                verdict=CLEAR_INSUFFICIENT_DATA,
                status_code=CLEAR_INSUFFICIENT_DATA,
                blocking_notam_ids=(),
                reasons=tuple(reasons),
                rationale=(
                    "No PENDING bulletin can be attributed to this corridor, but "
                    f"{unattributed_pending} quarantined bulletin(s) lack trustworthy spatial "
                    "evidence so full no-restriction attestation is not possible."
                ),
            )

        if reasons:
            # PENDING bulletins exist but every one is spatially disjoint on trusted grids.
            return ClearanceDecision(
                verdict=CLEAR_NO_RESTRICTION,
                status_code=CLEAR_NO_RESTRICTION,
                blocking_notam_ids=(),
                reasons=tuple(reasons),
                rationale=(
                    "All PENDING quarantined bulletins are spatially disjoint from this "
                    "corridor on trusted grid evidence; no restriction applies."
                ),
            )

        base = "Confirmed restriction hits present." if has_trusted_hits else "No active restriction."
        return ClearanceDecision(
            verdict=CLEAR_NO_RESTRICTION if not has_trusted_hits else "RESTRICTION_CONFIRMED",
            status_code=CLEAR_NO_RESTRICTION if not has_trusted_hits else "OK",
            blocking_notam_ids=(),
            reasons=(),
            rationale=(
                f"{base} No PENDING quarantined bulletins remain, so evidence is complete."
            ),
        )

    @staticmethod
    def _evidence_from_row(
        notam_id: str,
        evidence_dict: dict[str, Any],
        row: dict[str, Any],
    ) -> QuarantineEvidence:
        def _dim(key: str) -> DimensionEvidence:
            raw_dim = evidence_dict.get(key) or {}
            return DimensionEvidence(
                trust=str(raw_dim.get("trust", EVIDENCE_MISSING)),
                detail=str(raw_dim.get("detail", "")),
                value=raw_dim.get("value"),
            )

        if evidence_dict:
            return QuarantineEvidence(
                notam_id=notam_id,
                reason_codes=tuple(row.get("reason_codes", ())),
                spatial=_dim("spatial"),
                altitude=_dim("altitude"),
                temporal=_dim("temporal"),
                restriction=_dim("restriction"),
            )
        # Backfill evidence from the retained raw record if an older row lacks a snapshot.
        return extract_quarantine_evidence(
            notam_id,
            tuple(row.get("reason_codes", ())),
            row.get("raw_record", {}),
        )
