"""Contracts for the 4-state incident operational protocol FSM and nesting/loop limits."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from enum import Enum
from typing import Any


_ALARM_GRADE_DIGITS_RE = re.compile(r"^[0-9]+$")


def parse_alarm_grade_raw(raw: Any) -> tuple[int | None, str]:
    """Parse a raw alarm-grade value while preserving the original textual form.

    Returns ``(grade, original_text)`` where ``grade`` is the decimal integer when
    the stripped text is canonical ASCII digits, otherwise ``None``. Range
    validation (legal grades are ``1..5``) is performed by the authority guard so
    that illegal grades are rejected with their original value instead of being
    silently coerced to the lowest grade.
    """
    text = raw if isinstance(raw, str) else str(raw)
    stripped = text.strip()
    if _ALARM_GRADE_DIGITS_RE.match(stripped):
        return int(stripped), text
    return None, text


def is_legal_alarm_grade(grade: int | None) -> bool:
    """Legal fire alarm grades are the spec-defined integer range 1..5."""
    return grade is not None and 1 <= grade <= 5


class OperationalPhase(str, Enum):
    """Four-state firefighting dispatch operational lifecycle plus initial idle state."""

    IDLE = "IDLE"
    ASSESS = "ASSESS"
    INITIAL = "INITIAL"
    REINFORCE = "REINFORCE"
    EVACUATE = "EVACUATE"


class FrameEventKind(str, Enum):
    """Events emitted by the operational FSM to downstream guard, quarantine, and emit modules."""

    INFO_SEGMENT = "info_segment"
    ACTION_FRAME = "action_frame"
    FRAME_FAULT = "frame_fault"


class FsmFaultCode(str, Enum):
    """Structured FSM protocol violations routed to quarantine without stalling subsequent frames."""

    INVALID_PHASE_TRANSITION = "invalid_phase_transition"
    NESTING_DEPTH_EXCEEDED = "nesting_depth_exceeded"
    UNCLOSED_FRAME_INTERRUPTED = "unclosed_frame_interrupted"
    MISMATCHED_CLOSE_TAG = "mismatched_close_tag"
    TRUNCATED_EOF_FRAME = "truncated_eof_frame"
    MALFORMED_JSON_PAYLOAD = "malformed_json_payload"
    REPEAT_LOOP_GUARD = "repeat_loop_guard"
    LEXICAL_FAULT = "lexical_fault"


@dataclass(frozen=True)
class FsmLimits:
    """Configurable depth, loop, and payload bounds for the incident protocol FSM."""

    max_nesting_depth: int = 8
    max_repeat_loop: int = 3
    max_frame_attributes: int = 16


@dataclass(frozen=True)
class ParsedInfoSegment:
    """Safe informational reasoning or fireground brief segment eligible for incremental early-emit."""

    tag_name: str
    phase: OperationalPhase
    text: str
    attributes: dict[str, str]
    char_start: int
    char_end: int
    is_final_chunk: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "tag_name": self.tag_name,
            "phase": self.phase.value,
            "text": self.text,
            "attributes": dict(self.attributes),
            "char_start": self.char_start,
            "char_end": self.char_end,
            "is_final_chunk": self.is_final_chunk,
        }


@dataclass(frozen=True)
class ParsedActionFrame:
    """Complete action directive buffered for full commander authority and fleet validation."""

    tag_name: str
    target_phase: OperationalPhase
    alarm_level: int
    commander_tier: str
    plan_version: str
    idempotency_key: str
    attributes: dict[str, str]
    payload: dict[str, Any]
    raw_payload: str
    char_start: int
    char_end: int
    nesting_depth: int
    alarm_level_raw: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "tag_name": self.tag_name,
            "target_phase": self.target_phase.value,
            "alarm_level": self.alarm_level,
            "alarm_level_raw": self.alarm_level_raw,
            "commander_tier": self.commander_tier,
            "plan_version": self.plan_version,
            "idempotency_key": self.idempotency_key,
            "attributes": dict(self.attributes),
            "payload": self.payload,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "nesting_depth": self.nesting_depth,
        }


@dataclass(frozen=True)
class ParsedFrameFault:
    """Protocol or syntax violation isolated for quarantine while preserving stream continuity."""

    fault_code: FsmFaultCode
    detail: str
    tag_name: str
    current_phase: OperationalPhase
    char_start: int
    char_end: int
    raw_excerpt: str
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "fault_code": self.fault_code.value,
            "detail": self.detail,
            "tag_name": self.tag_name,
            "current_phase": self.current_phase.value,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "raw_excerpt": self.raw_excerpt,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class FsmEvent:
    """Tagged union emitted by IncidentActionFsm for each processed lexical token batch."""

    kind: FrameEventKind
    info: ParsedInfoSegment | None = None
    action: ParsedActionFrame | None = None
    fault: ParsedFrameFault | None = None
