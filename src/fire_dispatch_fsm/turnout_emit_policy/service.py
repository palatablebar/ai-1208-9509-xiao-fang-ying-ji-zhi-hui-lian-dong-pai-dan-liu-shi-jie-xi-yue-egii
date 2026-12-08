"""Business arbitration policy: early-emit fireground briefs vs full-buffered authority commits."""

from __future__ import annotations

from fire_dispatch_fsm.authority_tier_guard.contracts import GuardVerdictCode
from fire_dispatch_fsm.authority_tier_guard.service import AuthorityTierGuard
from fire_dispatch_fsm.command_wal_ledger.contracts import (
    FleetShortageError,
    IdempotencyConflictError,
    IncidentSessionRecord,
    StaleStateVersionError,
    TurnoutCommitRequest,
)
from fire_dispatch_fsm.command_wal_ledger.service import CommandWalLedger
from fire_dispatch_fsm.incident_action_fsm.contracts import (
    FrameEventKind,
    FsmEvent,
    OperationalPhase,
    ParsedActionFrame,
    ParsedFrameFault,
    ParsedInfoSegment,
)
from fire_dispatch_fsm.rogue_order_quarantine.contracts import ResyncDirective
from fire_dispatch_fsm.rogue_order_quarantine.service import RogueOrderQuarantine

from .contracts import (
    ArbitrationMode,
    ArbitrationResult,
    EmitEventKind,
    EmitPolicyConfig,
    TurnoutStreamEvent,
)


class TurnoutEmitPolicy:
    """Decides when to stream safe summaries immediately vs hold action orders for full WAL commit."""

    def __init__(
        self,
        ledger: CommandWalLedger,
        guard: AuthorityTierGuard,
        quarantine: RogueOrderQuarantine,
        config: EmitPolicyConfig | None = None,
    ) -> None:
        self._ledger = ledger
        self._guard = guard
        self._quarantine = quarantine
        self._config = config or EmitPolicyConfig()

    def arbitrate_events(
        self,
        fsm_events: list[FsmEvent],
        *,
        incident_id: str,
        stream_id: str,
        byte_watermark: int,
        char_watermark: int,
    ) -> ArbitrationResult:
        """Process FSM events through early-emit, authority-buffered commit, or quarantine lanes."""
        emitted: list[TurnoutStreamEvent] = []
        confirmed_phase: str | None = None
        rebind_needed = False
        circuit_open = False

        for fsm_event in fsm_events:
            session = self._ledger.get_session(incident_id, stream_id)
            if session is None:
                continue

            if fsm_event.kind == FrameEventKind.INFO_SEGMENT and fsm_event.info is not None:
                info_ev = self._handle_info_segment(fsm_event.info, session)
                if info_ev is not None:
                    emitted.append(info_ev)
                    confirmed_phase = fsm_event.info.phase.value
                continue

            if fsm_event.kind == FrameEventKind.FRAME_FAULT and fsm_event.fault is not None:
                fault_ev, needs_rebind = self._handle_fault(
                    fsm_event.fault, session, byte_offset=byte_watermark
                )
                emitted.append(fault_ev)
                rebind_needed = rebind_needed or needs_rebind
                continue

            if fsm_event.kind == FrameEventKind.ACTION_FRAME and fsm_event.action is not None:
                action_ev, phase_ok, needs_rebind, c_open = self._handle_action_frame(
                    fsm_event.action,
                    session,
                    byte_watermark=byte_watermark,
                    char_watermark=char_watermark,
                )
                emitted.append(action_ev)
                if phase_ok is not None:
                    confirmed_phase = phase_ok
                rebind_needed = rebind_needed or needs_rebind
                circuit_open = circuit_open or c_open

        return ArbitrationResult(
            events=tuple(emitted),
            confirmed_phase=confirmed_phase,
            rebind_needed=rebind_needed,
            circuit_open=circuit_open,
        )

    def _handle_info_segment(
        self,
        info: ParsedInfoSegment,
        session: IncidentSessionRecord,
    ) -> TurnoutStreamEvent | None:
        if not self._config.enable_early_info_emit:
            return None
        if info.tag_name == "PLAIN" and not self._config.emit_plain_prose_as_brief:
            return None
        if not info.text and info.is_final_chunk:
            return None
        return TurnoutStreamEvent(
            kind=EmitEventKind.EARLY_INFO_EMITTED,
            mode=ArbitrationMode.EARLY_INCREMENTAL,
            incident_id=session.incident_id,
            stream_id=session.stream_id,
            char_start=info.char_start,
            char_end=info.char_end,
            tag_name=info.tag_name,
            phase=info.phase.value,
            plan_version=session.bound_plan_version,
            plan_epoch=session.bound_epoch,
            summary_text=info.text,
            payload={"attributes": dict(info.attributes), "is_final_chunk": info.is_final_chunk},
        )

    def _handle_fault(
        self,
        fault: ParsedFrameFault,
        session: IncidentSessionRecord,
        *,
        byte_offset: int,
    ) -> tuple[TurnoutStreamEvent, bool]:
        outcome = self._quarantine.quarantine_fsm_fault(fault, session, byte_offset=byte_offset)
        event = TurnoutStreamEvent(
            kind=EmitEventKind.FRAME_QUARANTINED,
            mode=ArbitrationMode.ISOLATED_QUARANTINE,
            incident_id=session.incident_id,
            stream_id=session.stream_id,
            char_start=outcome.char_start,
            char_end=outcome.char_end,
            tag_name=fault.tag_name,
            phase=fault.current_phase.value,
            plan_version=outcome.plan_version,
            plan_epoch=outcome.plan_epoch,
            quarantine_id=outcome.record_id,
            reason_code=outcome.reason_code,
            payload={
                "category": outcome.category.value,
                "detail": outcome.detail,
                "resync": outcome.resync.value,
                "raw_excerpt": outcome.raw_excerpt,
            },
        )
        return event, outcome.resync == ResyncDirective.REBIND_PLAN_AND_CONTINUE

    def _handle_action_frame(
        self,
        frame: ParsedActionFrame,
        session: IncidentSessionRecord,
        *,
        byte_watermark: int,
        char_watermark: int,
    ) -> tuple[TurnoutStreamEvent, str | None, bool, bool]:
        # Full buffered authority, plan epoch, and fleet inventory check before any emit/commit
        decision = self._guard.evaluate_action(frame, session)
        if not decision.approved:
            outcome = self._quarantine.quarantine_denied_action(
                frame, decision, session, byte_offset=byte_watermark
            )
            event = TurnoutStreamEvent(
                kind=EmitEventKind.FRAME_QUARANTINED,
                mode=ArbitrationMode.ISOLATED_QUARANTINE,
                incident_id=session.incident_id,
                stream_id=session.stream_id,
                char_start=frame.char_start,
                char_end=frame.char_end,
                tag_name=frame.tag_name,
                phase=frame.target_phase.value,
                plan_version=decision.plan_version,
                plan_epoch=decision.plan_epoch,
                quarantine_id=outcome.record_id,
                reason_code=decision.verdict.value,
                payload={
                    "category": outcome.category.value,
                    "detail": decision.detail,
                    "commander_tier": decision.commander_tier,
                    "target_district": decision.target_district,
                    "is_cross_district": decision.is_cross_district,
                    "circuit_open": decision.circuit_open,
                    "resync": outcome.resync.value,
                    "hit_codes": decision.metadata.get(
                        "hit_codes", [decision.verdict.value]
                    ),
                    "all_hits": decision.metadata.get("hits", []),
                    "raw_alarm_level": decision.metadata.get(
                        "raw_alarm_level",
                        frame.attributes.get("level", str(frame.alarm_level)),
                    ),
                    "original_level": decision.metadata.get(
                        "original_level",
                        frame.attributes.get("level", str(frame.alarm_level)),
                    ),
                },
            )
            return (
                event,
                None,
                decision.verdict == GuardVerdictCode.STALE_PLAN_EPOCH,
                decision.circuit_open,
            )

        commit_req = TurnoutCommitRequest(
            idempotency_key=frame.idempotency_key,
            incident_id=session.incident_id,
            stream_id=session.stream_id,
            district=decision.target_district,
            plan_version=decision.plan_version,
            plan_epoch=decision.plan_epoch,
            expected_row_version=session.row_version,
            action_kind=frame.target_phase.value,
            alarm_level=frame.alarm_level,
            commander_tier=decision.commander_tier,
            vehicle_requests=decision.vehicle_requests,
            payload=frame.payload,
            char_start=frame.char_start,
            char_end=frame.char_end,
            next_byte_watermark=byte_watermark,
            next_char_watermark=char_watermark,
            next_fsm_phase=frame.target_phase.value,
            release_units=(frame.target_phase == OperationalPhase.EVACUATE),
        )
        try:
            committed = self._ledger.commit_turnout_atomic(commit_req)
        except StaleStateVersionError as exc:
            outcome = self._quarantine.quarantine_commit_conflict(
                frame,
                session,
                reason_code="stale_plan_epoch",
                detail=exc.message,
                byte_offset=byte_watermark,
                rebind_required=True,
            )
            return (
                TurnoutStreamEvent(
                    kind=EmitEventKind.FRAME_QUARANTINED,
                    mode=ArbitrationMode.ISOLATED_QUARANTINE,
                    incident_id=session.incident_id,
                    stream_id=session.stream_id,
                    char_start=frame.char_start,
                    char_end=frame.char_end,
                    tag_name=frame.tag_name,
                    phase=frame.target_phase.value,
                    plan_version=session.bound_plan_version,
                    plan_epoch=session.bound_epoch,
                    quarantine_id=outcome.record_id,
                    reason_code=outcome.reason_code,
                    payload={"detail": exc.message, "resync": outcome.resync.value},
                ),
                None,
                True,
                False,
            )
        except (FleetShortageError, IdempotencyConflictError) as exc:
            outcome = self._quarantine.quarantine_commit_conflict(
                frame,
                session,
                reason_code=exc.code.lower(),
                detail=exc.message,
                byte_offset=byte_watermark,
                rebind_required=False,
            )
            return (
                TurnoutStreamEvent(
                    kind=EmitEventKind.FRAME_QUARANTINED,
                    mode=ArbitrationMode.ISOLATED_QUARANTINE,
                    incident_id=session.incident_id,
                    stream_id=session.stream_id,
                    char_start=frame.char_start,
                    char_end=frame.char_end,
                    tag_name=frame.tag_name,
                    phase=frame.target_phase.value,
                    plan_version=decision.plan_version,
                    plan_epoch=decision.plan_epoch,
                    quarantine_id=outcome.record_id,
                    reason_code=outcome.reason_code,
                    payload={"detail": exc.message, "resync": outcome.resync.value},
                ),
                None,
                False,
                False,
            )

        ev_kind = (
            EmitEventKind.TURNOUT_DEDUPLICATED
            if committed.deduplicated
            else EmitEventKind.TURNOUT_COMMITTED
        )
        event = TurnoutStreamEvent(
            kind=ev_kind,
            mode=ArbitrationMode.BUFFERED_ATOMIC_AUTH,
            incident_id=committed.incident_id,
            stream_id=committed.stream_id,
            char_start=committed.char_start,
            char_end=committed.char_end,
            tag_name=frame.tag_name,
            phase=frame.target_phase.value,
            plan_version=committed.plan_version,
            plan_epoch=committed.plan_epoch,
            turnout_id=committed.idempotency_key,
            payload={
                "district": committed.district,
                "alarm_level": committed.alarm_level,
                "commander_tier": committed.commander_tier,
                "is_cross_district": decision.is_cross_district,
                "vehicle_requests": [
                    {"category": cat, "count": cnt} for cat, cnt in decision.vehicle_requests
                ],
                "order": committed.payload,
                "payload_sha256": committed.payload_sha256,
                "deduplicated": committed.deduplicated,
            },
        )
        return event, frame.target_phase.value, False, False
