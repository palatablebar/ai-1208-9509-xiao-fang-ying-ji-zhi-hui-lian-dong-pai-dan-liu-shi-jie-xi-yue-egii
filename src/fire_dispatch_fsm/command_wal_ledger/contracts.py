"""Foundation SQLite WAL ledger contracts for incident state, plan versions, and fleet reservations."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class LedgerError(Exception):
    """Base error raised by the command WAL ledger."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class StaleStateVersionError(LedgerError):
    """Raised when an optimistic-lock row version or plan epoch is outdated."""

    def __init__(self, message: str, expected_version: int, actual_version: int) -> None:
        super().__init__("STALE_STATE_VERSION", message)
        self.expected_version = expected_version
        self.actual_version = actual_version


class IdempotencyConflictError(LedgerError):
    """Raised when an idempotency key is reused with a different payload digest."""

    def __init__(self, idempotency_key: str, existing_digest: str, incoming_digest: str) -> None:
        super().__init__(
            "IDEMPOTENCY_CONFLICT",
            f"Idempotency key {idempotency_key!r} payload digest mismatch",
        )
        self.idempotency_key = idempotency_key
        self.existing_digest = existing_digest
        self.incoming_digest = incoming_digest


class FleetShortageError(LedgerError):
    """Raised when a district lacks enough idle vehicles for atomic reservation."""

    def __init__(self, district: str, category: str, requested: int, available: int) -> None:
        super().__init__(
            "FLEET_SHORTAGE",
            f"{district}/{category} needs {requested}, only {available} available",
        )
        self.district = district
        self.category = category
        self.requested = requested
        self.available = available


class SessionLifecycle(str, Enum):
    """Lifecycle status of an incident stream session in WAL storage."""

    ACTIVE = "active"
    STALE_REBIND_REQUIRED = "stale_rebind_required"
    CIRCUIT_OPEN = "circuit_open"
    CLOSED = "closed"


@dataclass(frozen=True)
class EmergencyPlanSpec:
    """Versioned emergency response plan governing tier thresholds and fleet quotas."""

    plan_version: str
    epoch: int
    max_level_by_tier: dict[str, int]
    max_units_by_tier: dict[str, int]
    restricted_categories: tuple[str, ...]
    min_tier_for_restricted: str
    cross_district_min_tier: str
    active: bool = True
    created_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_version": self.plan_version,
            "epoch": self.epoch,
            "max_level_by_tier": dict(self.max_level_by_tier),
            "max_units_by_tier": dict(self.max_units_by_tier),
            "restricted_categories": list(self.restricted_categories),
            "min_tier_for_restricted": self.min_tier_for_restricted,
            "cross_district_min_tier": self.cross_district_min_tier,
            "active": self.active,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class IncidentSessionRecord:
    """Persistent checkpoint for an active fire-dispatch stream session."""

    incident_id: str
    stream_id: str
    district: str
    bound_plan_version: str
    bound_epoch: int
    alarm_grade: int
    byte_watermark: int
    char_watermark: int
    fsm_phase: str
    status: SessionLifecycle
    row_version: int
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "district": self.district,
            "bound_plan_version": self.bound_plan_version,
            "bound_epoch": self.bound_epoch,
            "alarm_grade": self.alarm_grade,
            "byte_watermark": self.byte_watermark,
            "char_watermark": self.char_watermark,
            "fsm_phase": self.fsm_phase,
            "status": self.status.value,
            "row_version": self.row_version,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class FleetSlotRecord:
    """District vehicle inventory slot tracked with optimistic locking."""

    district: str
    category: str
    total_units: int
    occupied_units: int
    row_version: int

    @property
    def available_units(self) -> int:
        return max(0, self.total_units - self.occupied_units)

    def to_dict(self) -> dict[str, Any]:
        return {
            "district": self.district,
            "category": self.category,
            "total_units": self.total_units,
            "occupied_units": self.occupied_units,
            "available_units": self.available_units,
            "row_version": self.row_version,
        }


@dataclass(frozen=True)
class TurnoutCommitRequest:
    """Atomic dispatch order commit request against the WAL ledger."""

    idempotency_key: str
    incident_id: str
    stream_id: str
    district: str
    plan_version: str
    plan_epoch: int
    expected_row_version: int
    action_kind: str
    alarm_level: int
    commander_tier: str
    vehicle_requests: tuple[tuple[str, int], ...]
    payload: dict[str, Any]
    char_start: int
    char_end: int
    next_byte_watermark: int
    next_char_watermark: int
    next_fsm_phase: str
    release_units: bool = False


@dataclass(frozen=True)
class TurnoutCommitRecord:
    """Committed and idempotently persisted dispatch turnout order."""

    idempotency_key: str
    incident_id: str
    stream_id: str
    district: str
    plan_version: str
    plan_epoch: int
    action_kind: str
    alarm_level: int
    commander_tier: str
    payload: dict[str, Any]
    payload_sha256: str
    char_start: int
    char_end: int
    committed_at: str
    deduplicated: bool = False
    new_row_version: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "idempotency_key": self.idempotency_key,
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "district": self.district,
            "plan_version": self.plan_version,
            "plan_epoch": self.plan_epoch,
            "action_kind": self.action_kind,
            "alarm_level": self.alarm_level,
            "commander_tier": self.commander_tier,
            "payload": self.payload,
            "payload_sha256": self.payload_sha256,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "committed_at": self.committed_at,
            "deduplicated": self.deduplicated,
            "new_row_version": self.new_row_version,
        }


@dataclass(frozen=True)
class CircuitStateRecord:
    """Durable per-session authority circuit-breaker counter and latch state."""

    incident_id: str
    stream_id: str
    trip_count: int
    circuit_open: bool
    reset_by: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "trip_count": self.trip_count,
            "circuit_open": self.circuit_open,
            "reset_by": self.reset_by,
            "updated_at": self.updated_at,
        }


@dataclass(frozen=True)
class QuarantineAuditRecord:
    """Quarantined frame audit entry written to SQLite WAL."""

    record_id: str
    incident_id: str
    stream_id: str
    reason_code: str
    detail: str
    plan_version: str
    plan_epoch: int
    byte_offset: int
    char_start: int
    char_end: int
    raw_excerpt: str
    created_at: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "incident_id": self.incident_id,
            "stream_id": self.stream_id,
            "reason_code": self.reason_code,
            "detail": self.detail,
            "plan_version": self.plan_version,
            "plan_epoch": self.plan_epoch,
            "byte_offset": self.byte_offset,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "raw_excerpt": self.raw_excerpt,
            "created_at": self.created_at,
            "metadata": dict(self.metadata),
        }
