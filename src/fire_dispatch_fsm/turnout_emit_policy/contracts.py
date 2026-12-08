"""Contracts for incremental early-emit vs buffered-authority turnout arbitration."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class EmitEventKind(str, Enum):
    """Downstream dispatch stream events produced by the turnout emit arbiter."""

    EARLY_INFO_EMITTED = "early_info_emitted"
    TURNOUT_COMMITTED = "turnout_committed"
    TURNOUT_DEDUPLICATED = "turnout_deduplicated"
    FRAME_QUARANTINED = "frame_quarantined"
    PLAN_REBOUND = "plan_rebound"


class ArbitrationMode(str, Enum):
    """Describes whether an event was emitted incrementally or after full buffered verification."""

    EARLY_INCREMENTAL = "early_incremental"
    BUFFERED_ATOMIC_AUTH = "buffered_atomic_auth"
    ISOLATED_QUARANTINE = "isolated_quarantine"


@dataclass(frozen=True)
class EmitPolicyConfig:
    """Controls incremental summary emission and strict buffered validation behavior."""

    enable_early_info_emit: bool = True
    emit_plain_prose_as_brief: bool = False
    auto_rebind_after_isolation: bool = False


@dataclass(frozen=True)
class TurnoutStreamEvent:
    """Normalized output event emitted for fireground summaries, committed orders, or quarantines."""

    kind: EmitEventKind
    mode: ArbitrationMode
    incident_id: str
    stream_id: str
    char_start: int
    char_end: int
    tag_name: str
    phase: str
    plan_version: str
    plan_epoch: int
    summary_text: str = ""
    turnout_id: str = ""
    quarantine_id: str = ""
    reason_code: str = ""
    payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "mode": self.mode.value,
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "tag_name": self.tag_name,
            "phase": self.phase,
            "plan_version": self.plan_version,
            "plan_epoch": self.plan_epoch,
            "summary_text": self.summary_text,
            "turnout_id": self.turnout_id,
            "quarantine_id": self.quarantine_id,
            "reason_code": self.reason_code,
            "payload": dict(self.payload),
        }


@dataclass(frozen=True)
class ArbitrationResult:
    """Bundle of emitted events plus optional confirmed FSM phase returned to the coordinator."""

    events: tuple[TurnoutStreamEvent, ...]
    confirmed_phase: str | None = None
    rebind_needed: bool = False
    circuit_open: bool = False
