"""Quarantine service isolating escalated, malformed, truncated, or stale frames for safe resync."""

from __future__ import annotations

import hashlib
import re
import threading
from typing import Any

from fire_dispatch_fsm.authority_tier_guard.contracts import AuthorityDecision, GuardVerdictCode
from fire_dispatch_fsm.command_wal_ledger.contracts import IncidentSessionRecord, QuarantineAuditRecord
from fire_dispatch_fsm.command_wal_ledger.service import CommandWalLedger
from fire_dispatch_fsm.incident_action_fsm.contracts import (
    FsmFaultCode,
    ParsedActionFrame,
    ParsedFrameFault,
)

from .contracts import QuarantineCategory, QuarantineOutcome, QuarantineSummary, ResyncDirective

_RESYNC_MARKER_RE = re.compile(
    r"\[(?:THINK|BRIEF|ASSESS|DISPATCH|REINFORCE|EVACUATE)(?=[\s\]])",
    re.IGNORECASE,
)


def find_next_frame_marker(raw_text: str, start_offset: int = 0) -> int:
    """Locate the next valid protocol frame boundary for deterministic fault-replay recovery."""
    if start_offset < 0:
        start_offset = 0
    match = _RESYNC_MARKER_RE.search(raw_text, start_offset)
    return match.start() if match is not None else -1


def _deterministic_record_id(
    incident_id: str,
    stream_id: str,
    reason_code: str,
    char_start: int,
    char_end: int,
    raw_excerpt: str,
) -> str:
    seed = f"{incident_id}|{stream_id}|{reason_code}|{char_start}|{char_end}|{raw_excerpt[:128]}"
    return "qrn-" + hashlib.sha256(seed.encode("utf-8")).hexdigest()[:16]


class RogueOrderQuarantine:
    """Persists isolated faults/escalations to SQLite WAL and computes stream recovery directives."""

    def __init__(self, ledger: CommandWalLedger) -> None:
        self._ledger = ledger
        self._lock = threading.RLock()
        self._outcomes: dict[tuple[str, str], list[QuarantineOutcome]] = {}

    def quarantine_fsm_fault(
        self,
        fault: ParsedFrameFault,
        session: IncidentSessionRecord,
        *,
        byte_offset: int,
    ) -> QuarantineOutcome:
        """Isolate a syntax, truncation, depth, loop, or transition fault without stalling the stream."""
        if fault.fault_code == FsmFaultCode.TRUNCATED_EOF_FRAME:
            category = QuarantineCategory.TRUNCATION_EOF
        elif fault.metadata.get("aborted_on_rebind"):
            category = QuarantineCategory.PLAN_VERSION_DRIFT
        else:
            category = QuarantineCategory.PROTOCOL_SYNTAX

        resync = (
            ResyncDirective.REBIND_PLAN_AND_CONTINUE
            if category == QuarantineCategory.PLAN_VERSION_DRIFT
            else ResyncDirective.CONTINUE_NEXT_FRAME
        )
        return self._persist_outcome(
            incident_id=session.incident_id,
            stream_id=session.stream_id,
            category=category,
            reason_code=fault.fault_code.value,
            detail=fault.detail,
            resync=resync,
            plan_version=session.bound_plan_version,
            plan_epoch=session.bound_epoch,
            byte_offset=byte_offset,
            char_start=fault.char_start,
            char_end=fault.char_end,
            raw_excerpt=fault.raw_excerpt,
            metadata={"tag_name": fault.tag_name, "phase": fault.current_phase.value, **fault.metadata},
        )

    def quarantine_denied_action(
        self,
        frame: ParsedActionFrame,
        decision: AuthorityDecision,
        session: IncidentSessionRecord,
        *,
        byte_offset: int,
    ) -> QuarantineOutcome:
        """Isolate an escalated, plan-mismatched, or fleet-short dispatch frame.

        The audit record keeps every hit code/detail of a multi-violation frame
        together with the original alarm-level text, so a serious cross-district
        hazmat violation can never be lost behind the first (lower-risk) cause.
        """
        verdict = decision.verdict
        if verdict in {
            GuardVerdictCode.STALE_PLAN_EPOCH,
            GuardVerdictCode.PLAN_VERSION_MISMATCH,
            GuardVerdictCode.ALARM_GRADE_EXCEEDED,
        }:
            category = QuarantineCategory.PLAN_VERSION_DRIFT
            resync = (
                ResyncDirective.REBIND_PLAN_AND_CONTINUE
                if verdict == GuardVerdictCode.STALE_PLAN_EPOCH
                else ResyncDirective.CONTINUE_NEXT_FRAME
            )
        elif verdict == GuardVerdictCode.FLEET_CAPACITY_EXCEEDED:
            category = QuarantineCategory.CONCURRENCY_OR_FLEET
            resync = ResyncDirective.CONTINUE_NEXT_FRAME
        else:
            category = QuarantineCategory.AUTHORITY_ESCALATION
            resync = (
                ResyncDirective.HALT_UNTIL_REAUTH
                if decision.circuit_open
                else ResyncDirective.CONTINUE_NEXT_FRAME
            )

        # A frame that latches the circuit must always halt until re-auth, even when
        # its primary (first) cause belongs to another category lane.
        if decision.circuit_open:
            resync = ResyncDirective.HALT_UNTIL_REAUTH

        hit_dicts = [hit.to_dict() for hit in decision.hits]
        hit_codes = [hit.code.value for hit in decision.hits]
        if not hit_codes:
            hit_codes = [verdict.value]
            hit_dicts = [
                {
                    "code": verdict.value,
                    "detail": decision.detail,
                    "metadata": dict(decision.metadata),
                }
            ]
        raw_level = (
            decision.metadata.get("raw_alarm_level")
            or frame.attributes.get("level")
            or str(frame.alarm_level)
        )

        return self._persist_outcome(
            incident_id=session.incident_id,
            stream_id=session.stream_id,
            category=category,
            reason_code=verdict.value,
            detail=decision.detail,
            resync=resync,
            plan_version=decision.plan_version,
            plan_epoch=decision.plan_epoch,
            byte_offset=byte_offset,
            char_start=frame.char_start,
            char_end=frame.char_end,
            raw_excerpt=frame.raw_payload[:256],
            metadata={
                "tag_name": frame.tag_name,
                "commander_tier": decision.commander_tier,
                "target_district": decision.target_district,
                "circuit_open": decision.circuit_open,
                "circuit_tripped": decision.circuit_tripped,
                "hit_count": len(decision.hits) or 1,
                "hit_codes": hit_codes,
                "all_hit_codes": hit_codes,
                "all_reason_codes": hit_codes,
                "violations": hit_codes,
                "hits": hit_dicts,
                "all_hits": hit_dicts,
                "raw_alarm_level": str(raw_level),
                "original_level": str(raw_level),
                "alarm_level_raw": str(raw_level),
                "alarm_level": frame.alarm_level,
                **decision.metadata,
            },
        )

    def quarantine_commit_conflict(
        self,
        frame: ParsedActionFrame,
        session: IncidentSessionRecord,
        *,
        reason_code: str,
        detail: str,
        byte_offset: int,
        rebind_required: bool = False,
    ) -> QuarantineOutcome:
        """Isolate a directive rejected during atomic WAL commit (optimistic lock or fleet race)."""
        category = (
            QuarantineCategory.PLAN_VERSION_DRIFT
            if rebind_required
            else QuarantineCategory.CONCURRENCY_OR_FLEET
        )
        resync = (
            ResyncDirective.REBIND_PLAN_AND_CONTINUE
            if rebind_required
            else ResyncDirective.CONTINUE_NEXT_FRAME
        )
        return self._persist_outcome(
            incident_id=session.incident_id,
            stream_id=session.stream_id,
            category=category,
            reason_code=reason_code,
            detail=detail,
            resync=resync,
            plan_version=session.bound_plan_version,
            plan_epoch=session.bound_epoch,
            byte_offset=byte_offset,
            char_start=frame.char_start,
            char_end=frame.char_end,
            raw_excerpt=frame.raw_payload[:256],
            metadata={"tag_name": frame.tag_name, "idempotency_key": frame.idempotency_key},
        )

    def _persist_outcome(
        self,
        *,
        incident_id: str,
        stream_id: str,
        category: QuarantineCategory,
        reason_code: str,
        detail: str,
        resync: ResyncDirective,
        plan_version: str,
        plan_epoch: int,
        byte_offset: int,
        char_start: int,
        char_end: int,
        raw_excerpt: str,
        metadata: dict[str, Any],
    ) -> QuarantineOutcome:
        record_id = _deterministic_record_id(
            incident_id, stream_id, reason_code, char_start, char_end, raw_excerpt
        )
        audit = QuarantineAuditRecord(
            record_id=record_id,
            incident_id=incident_id,
            stream_id=stream_id,
            reason_code=reason_code,
            detail=detail,
            plan_version=plan_version,
            plan_epoch=plan_epoch,
            byte_offset=byte_offset,
            char_start=char_start,
            char_end=char_end,
            raw_excerpt=raw_excerpt[:256],
            metadata={"category": category.value, "resync": resync.value, **metadata},
        )
        self._ledger.record_quarantine(audit)
        outcome = QuarantineOutcome(
            record_id=record_id,
            incident_id=incident_id,
            stream_id=stream_id,
            category=category,
            reason_code=reason_code,
            detail=detail,
            resync=resync,
            plan_version=plan_version,
            plan_epoch=plan_epoch,
            byte_offset=byte_offset,
            char_start=char_start,
            char_end=char_end,
            raw_excerpt=raw_excerpt[:256],
            metadata=metadata,
        )
        with self._lock:
            self._outcomes.setdefault((incident_id, stream_id), []).append(outcome)
        return outcome

    def list_session_quarantines(self, incident_id: str, stream_id: str) -> list[QuarantineOutcome]:
        with self._lock:
            return list(self._outcomes.get((incident_id, stream_id), ()))

    def summarize_session(self, incident_id: str, stream_id: str) -> QuarantineSummary:
        items = self.list_session_quarantines(incident_id, stream_id)
        by_category: dict[str, int] = {}
        by_reason: dict[str, int] = {}
        for item in items:
            by_category[item.category.value] = by_category.get(item.category.value, 0) + 1
            by_reason[item.reason_code] = by_reason.get(item.reason_code, 0) + 1
        return QuarantineSummary(
            incident_id=incident_id,
            stream_id=stream_id,
            total_quarantined=len(items),
            by_category=by_category,
            by_reason=by_reason,
            last_resync=items[-1].resync if items else None,
        )
