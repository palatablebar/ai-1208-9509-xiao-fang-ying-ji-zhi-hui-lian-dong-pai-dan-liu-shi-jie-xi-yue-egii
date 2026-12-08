"""Public API for commander authority grading and escalation circuit breaking."""

from .contracts import (
    AuthorityDecision,
    AuthorityGuardConfig,
    CommanderTier,
    GuardHit,
    GuardVerdictCode,
)
from .service import AuthorityTierGuard

__all__ = [
    "AuthorityDecision",
    "AuthorityGuardConfig",
    "AuthorityTierGuard",
    "CommanderTier",
    "GuardHit",
    "GuardVerdictCode",
]
