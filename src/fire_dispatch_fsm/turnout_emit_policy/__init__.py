"""Public API for early-emit vs buffered-authority turnout arbitration."""

from .contracts import (
    ArbitrationMode,
    ArbitrationResult,
    EmitEventKind,
    EmitPolicyConfig,
    TurnoutStreamEvent,
)
from .service import TurnoutEmitPolicy

__all__ = [
    "ArbitrationMode",
    "ArbitrationResult",
    "EmitEventKind",
    "EmitPolicyConfig",
    "TurnoutEmitPolicy",
    "TurnoutStreamEvent",
]
