"""Authority tier validator and heavy-hazmat/cross-district escalation circuit breaker.

The per-session escalation counter is cumulative: it only grows when a frame
actually contains an over-authority allocation (unknown tier, level ceiling,
restricted hazmat, cross-district reinforcement, or unit cap). Ordinary approved
dispatches never reset it, and the counter plus the open latch are written to the
SQLite WAL ledger so a process restart restores the breaker state. Only a
DETACHMENT_DUTY-or-above confirmation explicitly resets the original session.
"""

from __future__ import annotations

import threading
from typing import Any

from fire_dispatch_fsm.command_wal_ledger.contracts import (
    EmergencyPlanSpec,
    IncidentSessionRecord,
    SessionLifecycle,
)
from fire_dispatch_fsm.command_wal_ledger.service import CommandWalLedger
from fire_dispatch_fsm.incident_action_fsm.contracts import (
    OperationalPhase,
    ParsedActionFrame,
    is_legal_alarm_grade,
    parse_alarm_grade_raw,
)

from .contracts import (
    AuthorityDecision,
    AuthorityGuardConfig,
    CommanderTier,
    GuardHit,
    GuardVerdictCode,
)

# Verdict codes that represent a cumulative "越级调拨" attempt. Rejections such as
# plan drift, invalid manifests, illegal grades, or fleet shortages do not count.
_ESCALATION_VERDICTS = frozenset(
    {
        GuardVerdictCode.UNKNOWN_COMMANDER_TIER,
        GuardVerdictCode.AUTHORITY_LEVEL_EXCEEDED,
        GuardVerdictCode.ESCALATION_HAZMAT_DENIED,
        GuardVerdictCode.ESCALATION_CROSS_DISTRICT_DENIED,
        GuardVerdictCode.TIER_UNIT_CAP_EXCEEDED,
    }
)


class AuthorityTierGuard:
    """Enforces commander rank limits, restricted hazmat escalation rules, and plan version checks."""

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
        # Restore durable circuit state so a restarted process keeps the latch.
        for state in self._ledger.list_circuit_states():
            key = (state.incident_id, state.stream_id)
            self._escalation_trips[key] = state.trip_count
            if state.circuit_open:
                self._circuit_open_sessions.add(key)

    def is_circuit_open(self, incident_id: str, stream_id: str) -> bool:
        with self._lock:
            return (incident_id, stream_id) in self._circuit_open_sessions

    def get_trip_count(self, incident_id: str, stream_id: str) -> int:
        with self._lock:
            return self._escalation_trips.get((incident_id, stream_id), 0)

    def get_circuit_snapshot(self, incident_id: str, stream_id: str) -> dict[str, Any]:
        with self._lock:
            key = (incident_id, stream_id)
            return {
                "trip_count": self._escalation_trips.get(key, 0),
                "circuit_open": key in self._circuit_open_sessions,
                "threshold": self._config.circuit_trip_threshold,
            }

    def reset_circuit(self, incident_id: str, stream_id: str, authorizing_tier: str) -> bool:
        """Reset an open authority circuit breaker only when authorized by DETACHMENT_DUTY+."""
        tier = CommanderTier.parse(authorizing_tier)
        if tier is None or tier < CommanderTier.DETACHMENT_DUTY:
            return False
        key = (incident_id, stream_id)
        with self._lock:
            self._escalation_trips[key] = 0
            self._circuit_open_sessions.discard(key)
            # Durable clear: the restored process must stay复归 in the same session.
            self._ledger.reset_circuit_state(incident_id, stream_id, tier.name)
        return True

    def _record_escalation_trip(self, key: tuple[str, str]) -> tuple[bool, int]:
        """Increment the session cumulative counter and persist the new latch state."""
        with self._lock:
            trips = self._escalation_trips.get(key, 0) + 1
            self._escalation_trips[key] = trips
            opened = trips >= self._config.circuit_trip_threshold
            if opened:
                self._circuit_open_sessions.add(key)
            else:
                self._circuit_open_sessions.discard(key)
            self._ledger.upsert_circuit_state(
                key[0], key[1], trips, opened
            )
            return opened, trips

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
        hits: tuple[GuardHit, ...] = (),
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
            hits=hits,
        )

    def evaluate_action(
        self,
        frame: ParsedActionFrame,
        session: IncidentSessionRecord,
    ) -> AuthorityDecision:
        """Validate all applicable rules and collect every violation on the frame.

        The first collected hit remains the primary ``verdict`` (preserving the
        historical first-cause code), while the complete ordered hit list is
        exposed via ``decision.hits`` / ``decision.metadata["hit_codes"]`` and is
        copied into the quarantine rejection record.
        """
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

        # 1. Session-level latched circuit breaker check (terminal until re-auth)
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
                metadata={
                    "trip_count": self.get_trip_count(*key),
                    "hit_codes": [GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN.value],
                    "all_hit_codes": [GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN.value],
                    "raw_alarm_level": frame.alarm_level_raw or str(frame.alarm_level),
                    "original_level": frame.alarm_level_raw or str(frame.alarm_level),
                },
                hits=(
                    GuardHit(
                        code=GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN,
                        detail="Session circuit breaker is open; re-auth required",
                        metadata={"trip_count": self.get_trip_count(*key)},
                    ),
                ),
            )

        # 2. Emergency plan epoch & explicit version propagation checks (terminal lanes)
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

        # 3. Collect every authority/grade/manifest/fleet violation instead of returning on the first.
        hits: list[GuardHit] = []
        escalation_hit = False

        def add_hit(code: GuardVerdictCode, detail: str, **hit_meta: Any) -> None:
            nonlocal escalation_hit
            hits.append(GuardHit(code=code, detail=detail, metadata=dict(hit_meta)))
            if code in _ESCALATION_VERDICTS:
                escalation_hit = True

        # 3a. Alarm grade: strict 1..5 validation with the original raw value retained
        grade, raw_level = parse_alarm_grade_raw(frame.alarm_level_raw or frame.alarm_level)
        grade_valid = is_legal_alarm_grade(grade)
        level_meta: dict[str, Any] = {
            "raw_alarm_level": raw_level,
            "frame_alarm_level": frame.alarm_level,
        }
        if not grade_valid:
            add_hit(
                GuardVerdictCode.INVALID_ALARM_LEVEL,
                f"Illegal alarm level {raw_level!r}: expected an integer grade in 1..5",
                **level_meta,
                allowed_min=1,
                allowed_max=5,
            )
        else:
            # Alarm grade ceiling check (handles mid-stream alarm grade downgrade)
            if frame.target_phase != OperationalPhase.EVACUATE and grade > session.alarm_grade:
                add_hit(
                    GuardVerdictCode.ALARM_GRADE_EXCEEDED,
                    f"Directive alarm level {grade} exceeds current incident grade {session.alarm_grade}",
                    directive_level=grade,
                    incident_grade=session.alarm_grade,
                    **level_meta,
                )

        # 3b. Commander tier parsing & alarm level authorization
        tier = CommanderTier.parse(frame.commander_tier)
        if tier is None:
            add_hit(
                GuardVerdictCode.UNKNOWN_COMMANDER_TIER,
                f"Unrecognized commander tier {frame.commander_tier!r}",
                commander_tier=frame.commander_tier,
                **level_meta,
            )
        else:
            max_level = int(plan.max_level_by_tier.get(tier.name, 1))
            if grade_valid and grade > max_level:
                add_hit(
                    GuardVerdictCode.AUTHORITY_LEVEL_EXCEEDED,
                    f"Commander {tier.name} capped at level {max_level}, requested level {grade}",
                    max_level=max_level,
                    requested_level=grade,
                    commander_tier=tier.name,
                    **level_meta,
                )

        # 4. Vehicle manifest validation
        vehicle_requests, manifest_err = self._extract_vehicle_requests(frame)
        if manifest_err is not None:
            add_hit(GuardVerdictCode.INVALID_VEHICLE_MANIFEST, manifest_err)
        total_units = sum(cnt for _, cnt in vehicle_requests)

        # 5. Restricted heavy-hazmat / foam escalation, cross-district reinforcement,
        #    and per-order unit cap — all evaluated and all hits retained.
        if tier is not None and manifest_err is None and frame.target_phase != OperationalPhase.EVACUATE:
            restricted_set = set(plan.restricted_categories)
            min_restricted = CommanderTier.parse(plan.min_tier_for_restricted) or CommanderTier.DETACHMENT_DUTY
            restricted_requested = [cat for cat, _ in vehicle_requests if cat in restricted_set]
            if restricted_requested and tier < min_restricted:
                add_hit(
                    GuardVerdictCode.ESCALATION_HAZMAT_DENIED,
                    (
                        f"Commander {tier.name} cannot dispatch restricted units {restricted_requested}; "
                        f"requires {min_restricted.name}"
                    ),
                    restricted_units=restricted_requested,
                    required_tier=min_restricted.name,
                    commander_tier=tier.name,
                    **level_meta,
                )

            cross_min = CommanderTier.parse(plan.cross_district_min_tier) or CommanderTier.BATTALION_CHIEF
            if is_cross_district and tier < cross_min:
                add_hit(
                    GuardVerdictCode.ESCALATION_CROSS_DISTRICT_DENIED,
                    (
                        f"Cross-district reinforcement to {target_district!r} denied for {tier.name}; "
                        f"requires {cross_min.name}"
                    ),
                    required_tier=cross_min.name,
                    target_district=target_district,
                    commander_tier=tier.name,
                    **level_meta,
                )

            unit_cap = int(plan.max_units_by_tier.get(tier.name, 2))
            if total_units > unit_cap:
                add_hit(
                    GuardVerdictCode.TIER_UNIT_CAP_EXCEEDED,
                    f"Commander {tier.name} unit cap is {unit_cap}, directive requests {total_units}",
                    unit_cap=unit_cap,
                    requested_units=total_units,
                    commander_tier=tier.name,
                )

        # 6. Real-time district fleet inventory check against WAL ledger (collect all shortages)
        if frame.target_phase != OperationalPhase.EVACUATE and vehicle_requests:
            slots = {slot.category: slot for slot in self._ledger.list_fleet_slots(target_district)}
            for cat, cnt in vehicle_requests:
                slot = slots.get(cat)
                avail = slot.available_units if slot is not None else 0
                if cnt > avail:
                    add_hit(
                        GuardVerdictCode.FLEET_CAPACITY_EXCEEDED,
                        (
                            f"District {target_district!r} lacks {cat} vehicles: "
                            f"requested {cnt}, available {avail}"
                        ),
                        category=cat,
                        requested=cnt,
                        available=avail,
                        target_district=target_district,
                    )

        if not hits:
            # Approved dispatch: the cumulative escalation counter is intentionally NOT
            # cleared here — only an explicit detachment-level circuit reset does that.
            return AuthorityDecision(
                approved=True,
                verdict=GuardVerdictCode.APPROVED,
                detail="Directive cleared authority tier, plan version, and fleet inventory checks",
                commander_tier=tier.name if tier is not None else frame.commander_tier,
                target_district=target_district,
                plan_version=plan.plan_version,
                plan_epoch=plan.epoch,
                vehicle_requests=vehicle_requests,
                total_units=total_units,
                is_cross_district=is_cross_district,
                circuit_tripped=False,
                circuit_open=False,
            )

        # One cumulative trip per offending dispatch frame carrying at least one 越级 hit.
        opened = False
        trips = self.get_trip_count(*key)
        if escalation_hit:
            opened, trips = self._record_escalation_trip(key)

        primary = hits[0]
        hit_codes = [hit.code.value for hit in hits]
        decision_metadata: dict[str, Any] = dict(primary.metadata)
        decision_metadata.update(
            {
                "raw_alarm_level": raw_level,
                "original_level": raw_level,
                "original_alarm_level": raw_level,
                "alarm_level_raw": raw_level,
                "hit_codes": hit_codes,
                "all_hit_codes": hit_codes,
                "hit_reasons": hit_codes,
                "reason_codes": hit_codes,
                "all_reason_codes": hit_codes,
                "all_reasons": hit_codes,
                "violation_codes": hit_codes,
                "violations": hit_codes,
                "hit_count": len(hits),
                "hits": [hit.to_dict() for hit in hits],
                "all_hits": [hit.to_dict() for hit in hits],
                "violation_details": [hit.to_dict() for hit in hits],
            }
        )
        if escalation_hit:
            decision_metadata["trip_count"] = trips

        return self._deny(
            verdict=primary.code,
            detail=primary.detail,
            commander_tier=tier.name if tier is not None else frame.commander_tier,
            target_district=target_district,
            plan=plan,
            vehicle_requests=vehicle_requests,
            total_units=total_units,
            is_cross_district=is_cross_district,
            circuit_tripped=escalation_hit,
            circuit_open=opened,
            metadata=decision_metadata,
            hits=tuple(hits),
        )
