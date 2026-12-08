"""Public API for the 4-state firefighting operational protocol FSM."""

from .contracts import (
    FrameEventKind,
    FsmEvent,
    FsmFaultCode,
    FsmLimits,
    OperationalPhase,
    ParsedActionFrame,
    ParsedFrameFault,
    ParsedInfoSegment,
)
from .service import ALLOWED_PHASE_TRANSITIONS, IncidentActionFsm

__all__ = [
    "ALLOWED_PHASE_TRANSITIONS",
    "FrameEventKind",
    "FsmEvent",
    "FsmFaultCode",
    "FsmLimits",
    "IncidentActionFsm",
    "OperationalPhase",
    "ParsedActionFrame",
    "ParsedFrameFault",
    "ParsedInfoSegment",
]
