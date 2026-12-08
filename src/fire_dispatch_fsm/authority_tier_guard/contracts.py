"""Contracts for commander authority grading, special-vehicle circuit breaking, and plan validation."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum, IntEnum
from typing import Any


class CommanderTier(IntEnum):
    """Five-level firefighting command hierarchy governing dispatch authority."""

    SHIFT_DISPATCHER = 1
    STATION_CAPTAIN = 2
    BATTALION_CHIEF = 3
    DETACHMENT_DUTY = 4
    BRIGADE_COMMANDER = 5

    @classmethod
    def parse(cls, raw: str) -> CommanderTier | None:
        key = raw.strip().upper()
        try:
            return cls[key]
        except KeyError:
            return None


class GuardVerdictCode(str, Enum):
    """Structured authorization and circuit-breaker decision codes."""

    APPROVED = "approved"
    UNKNOWN_COMMANDER_TIER = "unknown_commander_tier"
    INVALID_ALARM_LEVEL = "invalid_alarm_level"
    AUTHORITY_LEVEL_EXCEEDED = "authority_level_exceeded"
    ESCALATION_HAZMAT_DENIED = "escalation_hazmat_denied"
    ESCALATION_CROSS_DISTRICT_DENIED = "escalation_cross_district_denied"
    TIER_UNIT_CAP_EXCEEDED = "tier_unit_cap_exceeded"
    FLEET_CAPACITY_EXCEEDED = "fleet_capacity_exceeded"
    PLAN_VERSION_MISMATCH = "plan_version_mismatch"
    STALE_PLAN_EPOCH = "stale_plan_epoch"
    ALARM_GRADE_EXCEEDED = "alarm_grade_exceeded"
    INVALID_VEHICLE_MANIFEST = "invalid_vehicle_manifest"
    AUTHORITY_CIRCUIT_OPEN = "authority_circuit_open"


@dataclass(frozen=True)
class AuthorityGuardConfig:
    """Circuit-breaker sensitivity and special-equipment constraints."""

    circuit_trip_threshold: int = 3
    allowed_vehicle_categories: frozenset[str] = frozenset(
        {
            "pumper",
            "water_tanker",
            "rescue",
            "aerial_ladder",
            "heavy_hazmat",
            "foam_heavy",
            "high_rise_platform",
            "command_bus",
        }
    )
    require_explicit_plan_match: bool = True


@dataclass(frozen=True)
class GuardHit:
    """A single validated violation found on one action frame.

    A frame may carry several independent over-authority items; every hit is
    retained on the decision and copied into the rejection record so that a
    serious cross-district hazmat violation can never be masked by an earlier,
    lower-severity first cause.
    """

    code: GuardVerdictCode
    detail: str
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "code": self.code.value,
            "detail": self.detail,
            "metadata": dict(self.metadata),
        }


@dataclass(frozen=True)
class AuthorityDecision:
    """Result of validating an action frame against tier rules, plan epoch, and fleet slots."""

    approved: bool
    verdict: GuardVerdictCode
    detail: str
    commander_tier: str
    target_district: str
    plan_version: str
    plan_epoch: int
    vehicle_requests: tuple[tuple[str, int], ...] = field(default_factory=tuple)
    total_units: int = 0
    is_cross_district: bool = False
    circuit_tripped: bool = False
    circuit_open: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)
    hits: tuple[GuardHit, ...] = field(default_factory=tuple)

    @property
    def hit_codes(self) -> tuple[str, ...]:
        """All violation codes on the frame, in validation order (first == ``verdict``)."""
        return tuple(hit.code.value for hit in self.hits)

    @property
    def violations(self) -> tuple[GuardHit, ...]:
        """Alias for the full collected hit list."""
        return self.hits

    def to_dict(self) -> dict[str, Any]:
        return {
            "approved": self.approved,
            "verdict": self.verdict.value,
            "detail": self.detail,
            "commander_tier": self.commander_tier,
            "target_district": self.target_district,
            "plan_version": self.plan_version,
            "plan_epoch": self.plan_epoch,
            "vehicle_requests": [
                {"category": cat, "count": cnt} for cat, cnt in self.vehicle_requests
            ],
            "total_units": self.total_units,
            "is_cross_district": self.is_cross_district,
            "circuit_tripped": self.circuit_tripped,
            "circuit_open": self.circuit_open,
            "metadata": dict(self.metadata),
            "hit_codes": list(self.hit_codes),
            "hits": [hit.to_dict() for hit in self.hits],
        }
