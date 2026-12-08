"""Contracts for rogue order quarantine, escalation isolation, and safe stream resynchronization."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class QuarantineCategory(str, Enum):
    """High-level classification for quarantined frames."""

    AUTHORITY_ESCALATION = "authority_escalation"
    PROTOCOL_SYNTAX = "protocol_syntax"
    TRUNCATION_EOF = "truncation_eof"
    PLAN_VERSION_DRIFT = "plan_version_drift"
    CONCURRENCY_OR_FLEET = "concurrency_or_fleet"


class ResyncDirective(str, Enum):
    """Recovery action recommended to the stream pipeline after isolating a bad frame."""

    CONTINUE_NEXT_FRAME = "continue_next_frame"
    REBIND_PLAN_AND_CONTINUE = "rebind_plan_and_continue"
    HALT_UNTIL_REAUTH = "halt_until_reauth"


@dataclass(frozen=True)
class QuarantineOutcome:
    """Structured result of quarantining a rejected, escalated, or malformed directive."""

    record_id: str
    incident_id: str
    stream_id: str
    category: QuarantineCategory
    reason_code: str
    detail: str
    resync: ResyncDirective
    plan_version: str
    plan_epoch: int
    byte_offset: int
    char_start: int
    char_end: int
    raw_excerpt: str
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "category": self.category.value,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "resync": self.resync.value,
            "plan_version": self.plan_version,
            "plan_epoch": self.plan_epoch,
            "byte_offset": self.byte_offset,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "raw_excerpt": self.raw_excerpt,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class QuarantineSummary:
    """Per-session aggregate telemetry of quarantined frames by category."""

    incident_id: str
    stream_id: str
    total_quarantined: int
    by_category: dict[str, int]
    by_reason: dict[str, int]
    last_resync: ResyncDirective | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "total_quarantined": self.total_quarantined,
            "by_category": dict(self.by_category),
            "by_reason": dict(self.by_reason),
            "last_resync": self.last_resync.value if self.last_resync else None,
        }
