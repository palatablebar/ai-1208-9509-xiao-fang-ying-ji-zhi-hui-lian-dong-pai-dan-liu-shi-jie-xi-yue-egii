"""Authority tier validator and heavy-hazmat/cross-district escalation circuit breaker."""

from __future__ import annotations

import threading
from typing import Any

from fire_dispatch_fsm.command_wal_ledger.contracts import (
    EmergencyPlanSpec,
    IncidentSessionRecord,
    SessionLifecycle,
)
from fire_dispatch_fsm.command_wal_ledger.service import CommandWalLedger
from fire_dispatch_fsm.incident_action_fsm.contracts import OperationalPhase, ParsedActionFrame

from .contracts import AuthorityDecision, AuthorityGuardConfig, CommanderTier, GuardVerdictCode


class AuthorityTierGuard:
    """Enforces commander rank limits, restricted hazmat circuit breaking, and plan version checks."""

    def __init__(
        self,
        ledger: CommandWalLedger,
        config: AuthorityGuardConfig | None = None,
    ) -> None:
        self._ledger = ledger
        self._config = config or AuthorityGuardConfig()
        self._lock = threading.RLock()
        self._escalation_trips: dict[tuple[str, str], int] = {}
        self._circuit_open_sessions: set[tuple[str, str]] = set()

    def is_circuit_open(self, incident_id: str, stream_id: str) -> bool:
        with self._lock:
            return (incident_id, stream_id) in self._circuit_open_sessions

    def get_trip_count(self, incident_id: str, stream_id: str) -> int:
        with self._lock:
            return self._escalation_trips.get((incident_id, stream_id), 0)

    def reset_circuit(self, incident_id: str, stream_id: str, authorizing_tier: str) -> bool:
        """Reset an open authority circuit breaker only when authorized by DETACHMENT_DUTY+."""
        tier = CommanderTier.parse(authorizing_tier)
        if tier is None or tier < CommanderTier.DETACHMENT_DUTY:
            return False
        key = (incident_id, stream_id)
        with self._lock:
            self._escalation_trips[key] = 0
            self._circuit_open_sessions.discard(key)
        return True

    def _record_escalation_trip(self, key: tuple[str, str]) -> tuple[bool, int]:
        with self._lock:
            trips = self._escalation_trips.get(key, 0) + 1
            self._escalation_trips[key] = trips
            opened = trips >= self._config.circuit_trip_threshold
            if opened:
                self._circuit_open_sessions.add(key)
            return opened, trips

    def _clear_trips(self, key: tuple[str, str]) -> None:
        with self._lock:
            self._escalation_trips[key] = 0

    def _extract_vehicle_requests(
        self,
        frame: ParsedActionFrame,
    ) -> tuple[tuple[tuple[str, int], ...], str | None]:
        payload = frame.payload
        raw_vehicles = payload.get("vehicles")
        if frame.target_phase == OperationalPhase.EVACUATE:
            if raw_vehicles is None:
                units = payload.get("units", [])
                if not isinstance(units, list) or not units:
                    return (), "Evacuation directive requires non-empty 'units' or 'vehicles'"
                return (), None
        if not isinstance(raw_vehicles, list) or len(raw_vehicles) == 0:
            return (), f"[{frame.tag_name}] requires a non-empty 'vehicles' manifest"

        counts_by_cat: dict[str, int] = {}
        for idx, item in enumerate(raw_vehicles):
            if not isinstance(item, dict):
                return (), f"Vehicle entry #{idx} must be an object"
            cat = str(item.get("category", "")).strip().lower()
            cnt = item.get("count", 1)
            if not cat or cat not in self._config.allowed_vehicle_categories:
                return (), f"Unknown vehicle category {cat!r} at index {idx}"
            if isinstance(cnt, bool) or not isinstance(cnt, int) or cnt <= 0:
                return (), f"Vehicle count for {cat!r} must be a positive integer"
            counts_by_cat[cat] = counts_by_cat.get(cat, 0) + cnt
        return tuple(sorted(counts_by_cat.items())), None

    def _deny(
        self,
        *,
        verdict: GuardVerdictCode,
        detail: str,
        commander_tier: str,
        target_district: str,
        plan: EmergencyPlanSpec,
        vehicle_requests: tuple[tuple[str, int], ...] = (),
        total_units: int = 0,
        is_cross_district: bool = False,
        circuit_tripped: bool = False,
        circuit_open: bool = False,
        metadata: dict[str, Any] | None = None,
    ) -> AuthorityDecision:
        return AuthorityDecision(
            approved=False,
            verdict=verdict,
            detail=detail,
            commander_tier=commander_tier,
            target_district=target_district,
            plan_version=plan.plan_version,
            plan_epoch=plan.epoch,
            vehicle_requests=vehicle_requests,
            total_units=total_units,
            is_cross_district=is_cross_district,
            circuit_tripped=circuit_tripped,
            circuit_open=circuit_open,
            metadata=metadata or {},
        )

    def evaluate_action(
        self,
        frame: ParsedActionFrame,
        session: IncidentSessionRecord,
    ) -> AuthorityDecision:
        """Validate commander authority, special-vehicle escalation rules, plan epoch, and fleet stock."""
        plan = self._ledger.get_active_plan()
        key = (session.incident_id, session.stream_id)
        target_district = str(
            frame.payload.get("target_district")
            or frame.attributes.get("district")
            or session.district
        ).strip()
        is_cross_district = (
            target_district != session.district
            or bool(frame.payload.get("cross_district", False))
            or frame.attributes.get("kind", "").lower() == "cross_district"
        )

        # 1. Session-level latched circuit breaker check
        if self.is_circuit_open(session.incident_id, session.stream_id):
            return self._deny(
                verdict=GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN,
                detail=f"Session {session.incident_id}/{session.stream_id} circuit breaker is open; re-auth required",
                commander_tier=frame.commander_tier,
                target_district=target_district,
                plan=plan,
                is_cross_district=is_cross_district,
                circuit_tripped=True,
                circuit_open=True,
                metadata={"trip_count": self.get_trip_count(*key)},
            )

        # 2. Emergency plan epoch & version propagation check
        if session.bound_epoch != plan.epoch or session.status == SessionLifecycle.STALE_REBIND_REQUIRED:
            return self._deny(
                verdict=GuardVerdictCode.STALE_PLAN_EPOCH,
                detail=(
                    f"Session bound to plan {session.bound_plan_version} (epoch {session.bound_epoch}), "
                    f"active plan is {plan.plan_version} (epoch {plan.epoch})"
                ),
                commander_tier=frame.commander_tier,
                target_district=target_district,
                plan=plan,
                is_cross_district=is_cross_district,
                metadata={"session_epoch": session.bound_epoch, "active_epoch": plan.epoch},
            )

        if self._config.require_explicit_plan_match and frame.plan_version:
            if frame.plan_version != plan.plan_version:
                return self._deny(
                    verdict=GuardVerdictCode.PLAN_VERSION_MISMATCH,
                    detail=f"Directive targets plan {frame.plan_version!r}, active plan is {plan.plan_version!r}",
                    commander_tier=frame.commander_tier,
                    target_district=target_district,
                    plan=plan,
                    is_cross_district=is_cross_district,
                    metadata={"directive_plan": frame.plan_version, "active_plan": plan.plan_version},
                )

        # 3. Alarm grade ceiling check (handles mid-stream alarm grade downgrade)
        if frame.alarm_level > session.alarm_grade and frame.target_phase != OperationalPhase.EVACUATE:
            return self._deny(
                verdict=GuardVerdictCode.ALARM_GRADE_EXCEEDED,
                detail=(
                    f"Directive alarm level {frame.alarm_level} exceeds current incident grade {session.alarm_grade}"
                ),
                commander_tier=frame.commander_tier,
                target_district=target_district,
                plan=plan,
                is_cross_district=is_cross_district,
                metadata={"directive_level": frame.alarm_level, "incident_grade": session.alarm_grade},
            )

        # 4. Commander tier parsing & alarm level authorization
        tier = CommanderTier.parse(frame.commander_tier)
        if tier is None:
            opened, trips = self._record_escalation_trip(key)
            return self._deny(
                verdict=GuardVerdictCode.UNKNOWN_COMMANDER_TIER,
                detail=f"Unrecognized commander tier {frame.commander_tier!r}",
                commander_tier=frame.commander_tier,
                target_district=target_district,
                plan=plan,
                is_cross_district=is_cross_district,
                circuit_tripped=True,
                circuit_open=opened,
                metadata={"trip_count": trips},
            )

        max_level = int(plan.max_level_by_tier.get(tier.name, 1))
        if frame.alarm_level > max_level:
            opened, trips = self._record_escalation_trip(key)
            return self._deny(
                verdict=GuardVerdictCode.AUTHORITY_LEVEL_EXCEEDED,
                detail=f"Commander {tier.name} capped at level {max_level}, requested level {frame.alarm_level}",
                commander_tier=tier.name,
                target_district=target_district,
                plan=plan,
                is_cross_district=is_cross_district,
                circuit_tripped=True,
                circuit_open=opened,
                metadata={"max_level": max_level, "requested_level": frame.alarm_level, "trip_count": trips},
            )

        # 5. Vehicle manifest validation
        vehicle_requests, manifest_err = self._extract_vehicle_requests(frame)
        if manifest_err is not None:
            return self._deny(
                verdict=GuardVerdictCode.INVALID_VEHICLE_MANIFEST,
                detail=manifest_err,
                commander_tier=tier.name,
                target_district=target_district,
                plan=plan,
                is_cross_district=is_cross_district,
            )

        total_units = sum(cnt for _, cnt in vehicle_requests)

        # 6. Restricted heavy-hazmat / foam / aerial escalation circuit breaker
        restricted_set = set(plan.restricted_categories)
        min_restricted = CommanderTier.parse(plan.min_tier_for_restricted) or CommanderTier.DETACHMENT_DUTY
        restricted_requested = [cat for cat, _ in vehicle_requests if cat in restricted_set]
        if restricted_requested and tier < min_restricted and frame.target_phase != OperationalPhase.EVACUATE:
            opened, trips = self._record_escalation_trip(key)
            return self._deny(
                verdict=GuardVerdictCode.ESCALATION_HAZMAT_DENIED,
                detail=(
                    f"Commander {tier.name} cannot dispatch restricted units {restricted_requested}; "
                    f"requires {min_restricted.name}"
                ),
                commander_tier=tier.name,
                target_district=target_district,
                plan=plan,
                vehicle_requests=vehicle_requests,
                total_units=total_units,
                is_cross_district=is_cross_district,
                circuit_tripped=True,
                circuit_open=opened,
                metadata={
                    "restricted_units": restricted_requested,
                    "required_tier": min_restricted.name,
                    "trip_count": trips,
                },
            )

        # 7. Cross-district reinforcement escalation circuit breaker
        cross_min = CommanderTier.parse(plan.cross_district_min_tier) or CommanderTier.BATTALION_CHIEF
        if is_cross_district and tier < cross_min and frame.target_phase != OperationalPhase.EVACUATE:
            opened, trips = self._record_escalation_trip(key)
            return self._deny(
                verdict=GuardVerdictCode.ESCALATION_CROSS_DISTRICT_DENIED,
                detail=(
                    f"Cross-district reinforcement to {target_district!r} denied for {tier.name}; "
                    f"requires {cross_min.name}"
                ),
                commander_tier=tier.name,
                target_district=target_district,
                plan=plan,
                vehicle_requests=vehicle_requests,
                total_units=total_units,
                is_cross_district=True,
                circuit_tripped=True,
                circuit_open=opened,
                metadata={"required_tier": cross_min.name, "trip_count": trips},
            )

        # 8. Total unit cap per order for commander tier
        unit_cap = int(plan.max_units_by_tier.get(tier.name, 2))
        if total_units > unit_cap and frame.target_phase != OperationalPhase.EVACUATE:
            opened, trips = self._record_escalation_trip(key)
            return self._deny(
                verdict=GuardVerdictCode.TIER_UNIT_CAP_EXCEEDED,
                detail=f"Commander {tier.name} unit cap is {unit_cap}, directive requests {total_units}",
                commander_tier=tier.name,
                target_district=target_district,
                plan=plan,
                vehicle_requests=vehicle_requests,
                total_units=total_units,
                is_cross_district=is_cross_district,
                circuit_tripped=True,
                circuit_open=opened,
                metadata={"unit_cap": unit_cap, "requested_units": total_units, "trip_count": trips},
            )

        # 9. Real-time district fleet inventory check against WAL ledger
        if frame.target_phase != OperationalPhase.EVACUATE and vehicle_requests:
            slots = {slot.category: slot for slot in self._ledger.list_fleet_slots(target_district)}
            for cat, cnt in vehicle_requests:
                slot = slots.get(cat)
                avail = slot.available_units if slot is not None else 0
                if cnt > avail:
                    return self._deny(
                        verdict=GuardVerdictCode.FLEET_CAPACITY_EXCEEDED,
                        detail=f"District {target_district!r} lacks {cat} vehicles: requested {cnt}, available {avail}",
                        commander_tier=tier.name,
                        target_district=target_district,
                        plan=plan,
                        vehicle_requests=vehicle_requests,
                        total_units=total_units,
                        is_cross_district=is_cross_district,
                        metadata={"category": cat, "requested": cnt, "available": avail},
                    )

        self._clear_trips(key)
        return AuthorityDecision(
            approved=True,
            verdict=GuardVerdictCode.APPROVED,
            detail="Directive cleared authority tier, plan version, and fleet inventory checks",
            commander_tier=tier.name,
            target_district=target_district,
            plan_version=plan.plan_version,
            plan_epoch=plan.epoch,
            vehicle_requests=vehicle_requests,
            total_units=total_units,
            is_cross_district=is_cross_district,
            circuit_tripped=False,
            circuit_open=False,
        )
