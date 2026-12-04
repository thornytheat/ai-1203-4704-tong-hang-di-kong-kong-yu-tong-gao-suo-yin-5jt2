"""Contracts for quarantine evidence extraction and evidence-based dispatch clearance."""

from __future__ import annotations

from typing import Any, NamedTuple

# Evidence trust states -------------------------------------------------------
# TRUSTED  : the field parsed and passed its local validation, so it is usable.
# SUSPECT  : the field parsed but is semantically inverted/out of legal range.
# MISSING  : the field was absent or unparseable, so no trustworthy evidence exists.
EVIDENCE_TRUSTED = "TRUSTED"
EVIDENCE_SUSPECT = "SUSPECT"
EVIDENCE_MISSING = "MISSING"

# Quarantine lifecycle statuses persisted in the registry.
STATUS_PENDING = "PENDING"
STATUS_CORRECTED = "CORRECTED"

# Final dispatch clearance verdicts.
CLEAR_NO_RESTRICTION = "CLEAR_NO_RESTRICTION"
CLEAR_PENDING_VERIFICATION = "PENDING_VERIFICATION"
CLEAR_INSUFFICIENT_DATA = "INSUFFICIENT_DATA"

# Per-dimension blocking reason codes surfaced on the receipt.
REASON_SPATIAL_OVERLAP = "QUARANTINE_SPATIAL_OVERLAP"
REASON_ALTITUDE_UNKNOWN = "QUARANTINE_ALTITUDE_UNKNOWN"
REASON_ALTITUDE_OVERLAP = "QUARANTINE_ALTITUDE_OVERLAP"
REASON_TIME_UNKNOWN = "QUARANTINE_TIME_UNKNOWN"
REASON_TIME_OVERLAP = "QUARANTINE_TIME_OVERLAP"
REASON_NO_TRUSTED_SPATIAL_LINK = "QUARANTINE_NO_TRUSTED_SPATIAL_LINK"


class DimensionEvidence(NamedTuple):
    """Trust state plus any normalized value for one NOTAM evidence dimension."""

    trust: str
    detail: str
    value: Any = None

    def as_dict(self) -> dict[str, Any]:
        return {"trust": self.trust, "detail": self.detail, "value": self.value}


class QuarantineEvidence(NamedTuple):
    """Whatever trustworthy evidence a quarantined bulletin still carries."""

    notam_id: str
    reason_codes: tuple[str, ...]
    spatial: DimensionEvidence
    altitude: DimensionEvidence
    temporal: DimensionEvidence
    restriction: DimensionEvidence

    def as_dict(self) -> dict[str, Any]:
        return {
            "notam_id": self.notam_id,
            "reason_codes": list(self.reason_codes),
            "spatial": self.spatial.as_dict(),
            "altitude": self.altitude.as_dict(),
            "temporal": self.temporal.as_dict(),
            "restriction": self.restriction.as_dict(),
        }


class PendingClearanceReason(NamedTuple):
    """Why one PENDING quarantine bulletin blocks (or fails to clear) a corridor."""

    notam_id: str
    blocking: bool
    reason_codes: tuple[str, ...]
    evidence: dict[str, Any]

    def as_dict(self) -> dict[str, Any]:
        return {
            "notam_id": self.notam_id,
            "blocking": self.blocking,
            "reason_codes": list(self.reason_codes),
            "evidence": self.evidence,
        }


class ClearanceDecision(NamedTuple):
    """Evidence-based dispatch verdict distinguishing no-restriction from insufficient data."""

    verdict: str
    status_code: str
    blocking_notam_ids: tuple[str, ...]
    reasons: tuple[PendingClearanceReason, ...]
    rationale: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "verdict": self.verdict,
            "status_code": self.status_code,
            "blocking_notam_ids": list(self.blocking_notam_ids),
            "reasons": [r.as_dict() for r in self.reasons],
            "rationale": self.rationale,
        }
