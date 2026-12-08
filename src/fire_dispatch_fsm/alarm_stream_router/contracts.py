"""Contracts for multi-incident alarm stream routing, session isolation, and buffer quotas."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Any


class BackpressureReason(str, Enum):
    """Reason codes raised when bounded stream buffer limits are hit."""

    SESSION_BUFFER_OVERFLOW = "session_buffer_overflow"
    ROUTER_MEMORY_LIMIT = "router_memory_limit"
    SESSION_CLOSED = "session_closed"
    SESSION_NOT_REGISTERED = "session_not_registered"


class StreamBackpressureError(Exception):
    """Raised when incoming bytes exceed per-session or global router memory quotas."""

    def __init__(
        self,
        reason: BackpressureReason,
        incident_id: str,
        stream_id: str,
        message: str,
        *,
        buffered_bytes: int = 0,
        limit_bytes: int = 0,
    ) -> None:
        super().__init__(message)
        self.reason = reason
        self.incident_id = incident_id
        self.stream_id = stream_id
        self.message = message
        self.buffered_bytes = buffered_bytes
        self.limit_bytes = limit_bytes


@dataclass(frozen=True)
class RouterQuotaConfig:
    """Bounded memory limits enforced across active fire-dispatch stream sessions."""

    max_session_buffer_bytes: int = 65536
    max_total_buffer_bytes: int = 524288
    compaction_threshold_bytes: int = 4096
    max_active_sessions: int = 128

    def validate(self) -> None:
        if self.max_session_buffer_bytes <= 0:
            raise ValueError("max_session_buffer_bytes must be positive")
        if self.max_total_buffer_bytes < self.max_session_buffer_bytes:
            raise ValueError("max_total_buffer_bytes must be >= max_session_buffer_bytes")
        if self.compaction_threshold_bytes <= 0:
            raise ValueError("compaction_threshold_bytes must be positive")
        if self.max_active_sessions <= 0:
            raise ValueError("max_active_sessions must be positive")


@dataclass(frozen=True)
class SessionBufferSnapshot:
    """Point-in-time telemetry snapshot for a single isolated incident stream."""

    incident_id: str
    stream_id: str
    district: str
    bound_plan_version: str
    bound_epoch: int
    alarm_grade: int
    ledger_row_version: int
    unread_bytes: int
    total_ingested_bytes: int
    total_drained_bytes: int
    chunks_received: int
    compactions: int
    stale_version: bool
    closed: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "district": self.district,
            "bound_plan_version": self.bound_plan_version,
            "bound_epoch": self.bound_epoch,
            "alarm_grade": self.alarm_grade,
            "ledger_row_version": self.ledger_row_version,
            "unread_bytes": self.unread_bytes,
            "total_ingested_bytes": self.total_ingested_bytes,
            "total_drained_bytes": self.total_drained_bytes,
            "chunks_received": self.chunks_received,
            "compactions": self.compactions,
            "stale_version": self.stale_version,
            "closed": self.closed,
        }


@dataclass(frozen=True)
class IngestReceipt:
    """Acknowledgement returned when raw wire bytes enter a routed incident session."""

    incident_id: str
    stream_id: str
    accepted_bytes: int
    unread_bytes: int
    total_ingested_bytes: int
    bound_plan_version: str
    bound_epoch: int
    stale_version_detected: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "accepted_bytes": self.accepted_bytes,
            "unread_bytes": self.unread_bytes,
            "total_ingested_bytes": self.total_ingested_bytes,
            "bound_plan_version": self.bound_plan_version,
            "bound_epoch": self.bound_epoch,
            "stale_version_detected": self.stale_version_detected,
        }
