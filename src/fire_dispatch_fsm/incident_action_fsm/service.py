"""Four-state operational protocol FSM (ASSESS/INITIAL/REINFORCE/EVACUATE) with depth and loop guards."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

from fire_dispatch_fsm.bracket_cmd_scanner.contracts import (
    ACTION_PROTOCOL_TAGS,
    BracketLexToken,
    INFO_PROTOCOL_TAGS,
    LexTokenKind,
)

from .contracts import (
    FrameEventKind,
    FsmEvent,
    FsmFaultCode,
    FsmLimits,
    OperationalPhase,
    ParsedActionFrame,
    ParsedFrameFault,
    ParsedInfoSegment,
    parse_alarm_grade_raw,
)

ALLOWED_PHASE_TRANSITIONS: dict[OperationalPhase, frozenset[OperationalPhase]] = {
    OperationalPhase.IDLE: frozenset({OperationalPhase.ASSESS, OperationalPhase.INITIAL}),
    OperationalPhase.ASSESS: frozenset({OperationalPhase.ASSESS, OperationalPhase.INITIAL}),
    OperationalPhase.INITIAL: frozenset(
        {
            OperationalPhase.ASSESS,
            OperationalPhase.INITIAL,
            OperationalPhase.REINFORCE,
            OperationalPhase.EVACUATE,
        }
    ),
    OperationalPhase.REINFORCE: frozenset(
        {
            OperationalPhase.ASSESS,
            OperationalPhase.INITIAL,
            OperationalPhase.REINFORCE,
            OperationalPhase.EVACUATE,
        }
    ),
    OperationalPhase.EVACUATE: frozenset({OperationalPhase.ASSESS, OperationalPhase.EVACUATE}),
}


def _json_depth(value: Any, current: int = 1) -> int:
    if isinstance(value, dict):
        if not value:
            return current
        return max(_json_depth(v, current + 1) for v in value.values())
    if isinstance(value, list):
        if not value:
            return current
        return max(_json_depth(v, current + 1) for v in value)
    return current


def _reject_non_finite(token: str) -> Any:
    raise ValueError(f"Non-finite JSON constant rejected: {token}")


@dataclass
class _OpenFrameSlot:
    tag_name: str
    is_action: bool
    attributes: dict[str, str]
    char_start: int
    payload_chunks: list[str] = field(default_factory=list)
    json_max_depth: int = 0


class IncidentActionFsm:
    """Stateful protocol machine translating lexical bracket tokens into validated frame events."""

    def __init__(
        self,
        limits: FsmLimits | None = None,
        *,
        initial_phase: OperationalPhase = OperationalPhase.IDLE,
    ) -> None:
        self._limits = limits or FsmLimits()
        self._phase = initial_phase
        self._stack: list[_OpenFrameSlot] = []
        self._last_action_digest: str = ""
        self._consecutive_repeats = 0
        self._frame_seq = 0
        self._suppressed_depth_overflow = False

    @property
    def phase(self) -> OperationalPhase:
        return self._phase

    @property
    def open_depth(self) -> int:
        return len(self._stack)

    @property
    def has_inflight_action(self) -> bool:
        return any(slot.is_action for slot in self._stack)

    def confirm_phase(self, phase: OperationalPhase) -> None:
        """Advance confirmed operational phase only after downstream authority checks succeed."""
        self._phase = phase

    def abort_inflight_frames(self, reason_detail: str, char_pos: int) -> list[FsmEvent]:
        """Discard uncommitted open frames (e.g., upon plan version upgrade or alarm downgrade)."""
        events: list[FsmEvent] = []
        while self._stack:
            slot = self._stack.pop()
            raw = "".join(slot.payload_chunks)
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.UNCLOSED_FRAME_INTERRUPTED,
                        detail=reason_detail,
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=char_pos,
                        raw_excerpt=raw[:256],
                        metadata={"aborted_on_rebind": True},
                    ),
                )
            )
        self._suppressed_depth_overflow = False
        return events

    def consume_tokens(self, tokens: list[BracketLexToken]) -> list[FsmEvent]:
        """Process a batch of lexical tokens and emit info segments, action frames, or faults."""
        events: list[FsmEvent] = []
        for token in tokens:
            if token.kind == LexTokenKind.LEX_FAULT:
                self._handle_lex_fault(token, events)
            elif token.kind == LexTokenKind.OPEN_TAG:
                self._handle_open_tag(token, events)
            elif token.kind == LexTokenKind.TEXT_SPAN:
                self._handle_text_span(token, events)
            elif token.kind == LexTokenKind.PAYLOAD_BODY:
                self._handle_payload_body(token, events)
            elif token.kind == LexTokenKind.CLOSE_TAG:
                self._handle_close_tag(token, events)
        return events

    def finalize(self, eof_char_pos: int) -> list[FsmEvent]:
        """Handle stream EOF by converting any unclosed frames into explicit truncation faults."""
        events: list[FsmEvent] = []
        while self._stack:
            slot = self._stack.pop()
            excerpt = "".join(slot.payload_chunks)[:256]
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.TRUNCATED_EOF_FRAME,
                        detail=f"Unclosed [{slot.tag_name}] frame truncated at EOF",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=eof_char_pos,
                        raw_excerpt=excerpt,
                        metadata={"is_action": slot.is_action},
                    ),
                )
            )
        self._suppressed_depth_overflow = False
        return events

    def _target_phase_for_action(self, tag_name: str, attrs: dict[str, str]) -> OperationalPhase:
        if tag_name == "EVACUATE":
            return OperationalPhase.EVACUATE
        if tag_name == "REINFORCE":
            return OperationalPhase.REINFORCE
        mode = attrs.get("mode", attrs.get("kind", "")).lower()
        if mode in {"reinforce", "cross_district", "escalation"}:
            return OperationalPhase.REINFORCE
        if mode in {"evacuate", "retreat", "withdraw"}:
            return OperationalPhase.EVACUATE
        return OperationalPhase.INITIAL

    def _handle_lex_fault(self, token: BracketLexToken, events: list[FsmEvent]) -> None:
        # Clear any corrupted open action slot on lexical overflow/truncation so next frame resyncs
        if self._stack and self._stack[-1].is_action:
            self._stack.pop()
        events.append(
            FsmEvent(
                kind=FrameEventKind.FRAME_FAULT,
                fault=ParsedFrameFault(
                    fault_code=FsmFaultCode.LEXICAL_FAULT,
                    detail=f"Lexical fault ({token.fault_code.value if token.fault_code else 'unknown'})",
                    tag_name=token.tag_name or "UNKNOWN",
                    current_phase=self._phase,
                    char_start=token.char_start,
                    char_end=token.char_end,
                    raw_excerpt=token.text[:256],
                    metadata={"lex_fault": token.fault_code.value if token.fault_code else "unknown"},
                ),
            )
        )

    def _handle_open_tag(self, token: BracketLexToken, events: list[FsmEvent]) -> None:
        tag = token.tag_name
        is_action = tag in ACTION_PROTOCOL_TAGS
        attrs = token.attr_dict

        # If an unclosed action frame is still on stack, interrupt & quarantine it before resyncing
        if self._stack and self._stack[-1].is_action:
            stale = self._stack.pop()
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.UNCLOSED_FRAME_INTERRUPTED,
                        detail=f"Action [{stale.tag_name}] was not closed before [{tag}] started",
                        tag_name=stale.tag_name,
                        current_phase=self._phase,
                        char_start=stale.char_start,
                        char_end=token.char_start,
                        raw_excerpt="".join(stale.payload_chunks)[:256],
                        metadata={"interrupted_by": tag},
                    ),
                )
            )

        if len(self._stack) + 1 > self._limits.max_nesting_depth:
            self._suppressed_depth_overflow = True
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.NESTING_DEPTH_EXCEEDED,
                        detail=f"Tag nesting depth {len(self._stack) + 1} exceeds limit {self._limits.max_nesting_depth}",
                        tag_name=tag,
                        current_phase=self._phase,
                        char_start=token.char_start,
                        char_end=token.char_end,
                        raw_excerpt=f"[{tag}]",
                        metadata={"depth": len(self._stack) + 1, "limit": self._limits.max_nesting_depth},
                    ),
                )
            )
            return

        if len(attrs) > self._limits.max_frame_attributes:
            attrs = dict(list(attrs.items())[: self._limits.max_frame_attributes])

        self._stack.append(
            _OpenFrameSlot(
                tag_name=tag,
                is_action=is_action,
                attributes=attrs,
                char_start=token.char_start,
            )
        )

    def _handle_text_span(self, token: BracketLexToken, events: list[FsmEvent]) -> None:
        if not token.text:
            return
        if not self._stack:
            # Top-level whitespace between protocol frames is harmless; non-empty text emits as BRIEF
            if token.text.strip():
                events.append(
                    FsmEvent(
                        kind=FrameEventKind.INFO_SEGMENT,
                        info=ParsedInfoSegment(
                            tag_name="PLAIN",
                            phase=OperationalPhase.ASSESS,
                            text=token.text,
                            attributes={},
                            char_start=token.char_start,
                            char_end=token.char_end,
                            is_final_chunk=False,
                        ),
                    )
                )
            return
        top = self._stack[-1]
        if top.tag_name in INFO_PROTOCOL_TAGS:
            if self._phase in {OperationalPhase.IDLE, OperationalPhase.EVACUATE}:
                self._phase = OperationalPhase.ASSESS
            events.append(
                FsmEvent(
                    kind=FrameEventKind.INFO_SEGMENT,
                    info=ParsedInfoSegment(
                        tag_name=top.tag_name,
                        phase=OperationalPhase.ASSESS,
                        text=token.text,
                        attributes=dict(top.attributes),
                        char_start=token.char_start,
                        char_end=token.char_end,
                        is_final_chunk=False,
                    ),
                )
            )

    def _handle_payload_body(self, token: BracketLexToken, events: list[FsmEvent]) -> None:
        if not self._stack:
            return
        top = self._stack[-1]
        if top.is_action:
            top.payload_chunks.append(token.text)
            top.json_max_depth = max(top.json_max_depth, token.json_max_depth)

    def _handle_close_tag(self, token: BracketLexToken, events: list[FsmEvent]) -> None:
        tag = token.tag_name
        if self._suppressed_depth_overflow and (not self._stack or self._stack[-1].tag_name != tag):
            self._suppressed_depth_overflow = False
            return
        if not self._stack:
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.MISMATCHED_CLOSE_TAG,
                        detail=f"Unexpected closing tag [/{tag}] with no open frame",
                        tag_name=tag,
                        current_phase=self._phase,
                        char_start=token.char_start,
                        char_end=token.char_end,
                        raw_excerpt=f"[/{tag}]",
                    ),
                )
            )
            return

        top = self._stack[-1]
        if top.tag_name != tag:
            # Unwind if an outer tag is being closed while an inner tag was left open
            match_idx = -1
            for idx in range(len(self._stack) - 1, -1, -1):
                if self._stack[idx].tag_name == tag:
                    match_idx = idx
                    break
            if match_idx >= 0:
                while len(self._stack) - 1 > match_idx:
                    dangling = self._stack.pop()
                    events.append(
                        FsmEvent(
                            kind=FrameEventKind.FRAME_FAULT,
                            fault=ParsedFrameFault(
                                fault_code=FsmFaultCode.MISMATCHED_CLOSE_TAG,
                                detail=f"Unclosed [{dangling.tag_name}] abandoned by outer [/{tag}]",
                                tag_name=dangling.tag_name,
                                current_phase=self._phase,
                                char_start=dangling.char_start,
                                char_end=token.char_end,
                                raw_excerpt="".join(dangling.payload_chunks)[:256],
                            ),
                        )
                    )
                top = self._stack[-1]
            else:
                if top.is_action:
                    self._stack.pop()
                events.append(
                    FsmEvent(
                        kind=FrameEventKind.FRAME_FAULT,
                        fault=ParsedFrameFault(
                            fault_code=FsmFaultCode.MISMATCHED_CLOSE_TAG,
                            detail=f"Closing [/{tag}] does not match open [{top.tag_name}]",
                            tag_name=tag,
                            current_phase=self._phase,
                            char_start=token.char_start,
                            char_end=token.char_end,
                            raw_excerpt=f"[/{tag}]",
                        ),
                    )
                )
                return

        slot = self._stack.pop()
        if not slot.is_action:
            if self._phase in {OperationalPhase.IDLE, OperationalPhase.EVACUATE}:
                self._phase = OperationalPhase.ASSESS
            events.append(
                FsmEvent(
                    kind=FrameEventKind.INFO_SEGMENT,
                    info=ParsedInfoSegment(
                        tag_name=slot.tag_name,
                        phase=OperationalPhase.ASSESS,
                        text="",
                        attributes=dict(slot.attributes),
                        char_start=slot.char_start,
                        char_end=token.char_end,
                        is_final_chunk=True,
                    ),
                )
            )
            return

        self._emit_completed_action(slot, token.char_end, events)

    def _emit_completed_action(self, slot: _OpenFrameSlot, end_pos: int, events: list[FsmEvent]) -> None:
        raw_payload = "".join(slot.payload_chunks).strip()
        target_phase = self._target_phase_for_action(slot.tag_name, slot.attributes)
        total_depth = len(self._stack) + 1 + slot.json_max_depth

        if total_depth > self._limits.max_nesting_depth:
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.NESTING_DEPTH_EXCEEDED,
                        detail=f"Payload depth {total_depth} exceeds limit {self._limits.max_nesting_depth}",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=end_pos,
                        raw_excerpt=raw_payload[:256],
                        metadata={"depth": total_depth, "limit": self._limits.max_nesting_depth},
                    ),
                )
            )
            return

        if target_phase not in ALLOWED_PHASE_TRANSITIONS[self._phase]:
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.INVALID_PHASE_TRANSITION,
                        detail=f"Illegal operational transition {self._phase.value} -> {target_phase.value}",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=end_pos,
                        raw_excerpt=raw_payload[:256],
                        metadata={"from_phase": self._phase.value, "to_phase": target_phase.value},
                    ),
                )
            )
            return

        try:
            parsed = json.loads(raw_payload, parse_constant=_reject_non_finite)
        except (ValueError, TypeError) as exc:
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.MALFORMED_JSON_PAYLOAD,
                        detail=f"Invalid JSON payload inside [{slot.tag_name}]: {exc}",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=end_pos,
                        raw_excerpt=raw_payload[:256],
                    ),
                )
            )
            return

        if not isinstance(parsed, dict):
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.MALFORMED_JSON_PAYLOAD,
                        detail=f"[{slot.tag_name}] payload must be a JSON object",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=end_pos,
                        raw_excerpt=raw_payload[:256],
                    ),
                )
            )
            return

        actual_json_depth = _json_depth(parsed, 1)
        if len(self._stack) + 1 + actual_json_depth > self._limits.max_nesting_depth:
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.NESTING_DEPTH_EXCEEDED,
                        detail=f"JSON nesting depth {actual_json_depth} exceeds limit {self._limits.max_nesting_depth}",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=end_pos,
                        raw_excerpt=raw_payload[:256],
                    ),
                )
            )
            return

        repeat_sig = hashlib.sha256(
            json.dumps(
                {"tag": slot.tag_name, "attrs": sorted(slot.attributes.items()), "payload": parsed},
                ensure_ascii=False,
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()
        if repeat_sig == self._last_action_digest:
            self._consecutive_repeats += 1
        else:
            self._last_action_digest = repeat_sig
            self._consecutive_repeats = 1
        if self._consecutive_repeats > self._limits.max_repeat_loop:
            events.append(
                FsmEvent(
                    kind=FrameEventKind.FRAME_FAULT,
                    fault=ParsedFrameFault(
                        fault_code=FsmFaultCode.REPEAT_LOOP_GUARD,
                        detail=f"Identical [{slot.tag_name}] directive repeated {self._consecutive_repeats} times",
                        tag_name=slot.tag_name,
                        current_phase=self._phase,
                        char_start=slot.char_start,
                        char_end=end_pos,
                        raw_excerpt=raw_payload[:256],
                        metadata={"repeats": self._consecutive_repeats},
                    ),
                )
            )
            return

        self._frame_seq += 1
        level_raw = slot.attributes.get("level")
        if level_raw is None:
            payload_level = parsed.get("alarm_level", 1)
            level_raw = payload_level if isinstance(payload_level, str) else str(payload_level)
        # Preserve the original level text for rejection records; a non-numeric or
        # out-of-range value is carried verbatim and rejected by the authority guard
        # instead of being silently coerced to the lowest grade (1).
        grade_parsed, level_raw_text = parse_alarm_grade_raw(level_raw)
        alarm_level = grade_parsed if grade_parsed is not None else 0

        commander_tier = slot.attributes.get("commander", str(parsed.get("commander", "SHIFT_DISPATCHER"))).upper()
        plan_version = slot.attributes.get("plan", str(parsed.get("plan_version", "")))
        idem_key = slot.attributes.get("key") or str(parsed.get("idempotency_key", ""))
        if not idem_key:
            idem_key = f"auto-{slot.tag_name.lower()}-{slot.char_start}-{repeat_sig[:12]}"

        events.append(
            FsmEvent(
                kind=FrameEventKind.ACTION_FRAME,
                action=ParsedActionFrame(
                    tag_name=slot.tag_name,
                    target_phase=target_phase,
                    alarm_level=alarm_level,
                    alarm_level_raw=level_raw_text,
                    commander_tier=commander_tier,
                    plan_version=plan_version,
                    idempotency_key=idem_key,
                    attributes=dict(slot.attributes),
                    payload=parsed,
                    raw_payload=raw_payload,
                    char_start=slot.char_start,
                    char_end=end_pos,
                    nesting_depth=len(self._stack) + 1 + actual_json_depth,
                ),
            )
        )
