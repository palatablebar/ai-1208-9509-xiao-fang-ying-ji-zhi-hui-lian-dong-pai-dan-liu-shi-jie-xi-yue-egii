"""Unit tests for commander authority grading, hazmat circuit breaking, and plan validation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fire_dispatch_fsm.authority_tier_guard import (
    AuthorityGuardConfig,
    AuthorityTierGuard,
    GuardVerdictCode,
)
from fire_dispatch_fsm.command_wal_ledger import CommandWalLedger
from fire_dispatch_fsm.incident_action_fsm import OperationalPhase, ParsedActionFrame


def _make_frame(
    *,
    tag_name: str = "DISPATCH",
    target_phase: OperationalPhase = OperationalPhase.INITIAL,
    alarm_level: int = 2,
    commander_tier: str = "STATION_CAPTAIN",
    plan_version: str = "v1",
    payload: dict | None = None,
    attributes: dict[str, str] | None = None,
) -> ParsedActionFrame:
    body = payload or {"vehicles": [{"category": "pumper", "count": 2}]}
    return ParsedActionFrame(
        tag_name=tag_name,
        target_phase=target_phase,
        alarm_level=alarm_level,
        commander_tier=commander_tier,
        plan_version=plan_version,
        idempotency_key="k-guard-1",
        attributes=attributes or {},
        payload=body,
        raw_payload="{}",
        char_start=0,
        char_end=30,
        nesting_depth=2,
    )


class TestAuthorityTierGuard(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = CommandWalLedger(Path(self._tmp.name) / "guard.sqlite3")
        self.guard = AuthorityTierGuard(self.ledger, AuthorityGuardConfig(circuit_trip_threshold=3))

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_shift_dispatcher_blocked_from_heavy_hazmat_escalation(self) -> None:
        sess = self.ledger.register_session("INC-G1", "s1", "harbor_chem", alarm_grade=4)
        frame = _make_frame(
            alarm_level=1,
            commander_tier="SHIFT_DISPATCHER",
            payload={"vehicles": [{"category": "heavy_hazmat", "count": 1}]},
        )
        decision = self.guard.evaluate_action(frame, sess)
        self.assertFalse(decision.approved)
        self.assertEqual(decision.verdict, GuardVerdictCode.ESCALATION_HAZMAT_DENIED)
        self.assertTrue(decision.circuit_tripped)

    def test_cross_district_reinforcement_requires_battalion_or_higher(self) -> None:
        sess = self.ledger.register_session("INC-G2", "s1", "east_zone", alarm_grade=3)
        frame = _make_frame(
            tag_name="REINFORCE",
            target_phase=OperationalPhase.REINFORCE,
            alarm_level=2,
            commander_tier="STATION_CAPTAIN",
            payload={
                "target_district": "harbor_chem",
                "cross_district": True,
                "vehicles": [{"category": "pumper", "count": 2}],
            },
        )
        decision = self.guard.evaluate_action(frame, sess)
        self.assertFalse(decision.approved)
        self.assertEqual(decision.verdict, GuardVerdictCode.ESCALATION_CROSS_DISTRICT_DENIED)
        self.assertTrue(decision.is_cross_district)

    def test_detachment_duty_approved_for_restricted_hazmat_and_cross_district(self) -> None:
        sess = self.ledger.register_session("INC-G3", "s1", "east_zone", alarm_grade=4)
        frame = _make_frame(
            tag_name="REINFORCE",
            target_phase=OperationalPhase.REINFORCE,
            alarm_level=4,
            commander_tier="DETACHMENT_DUTY",
            payload={
                "target_district": "harbor_chem",
                "cross_district": True,
                "vehicles": [{"category": "heavy_hazmat", "count": 1}, {"category": "foam_heavy", "count": 1}],
            },
        )
        decision = self.guard.evaluate_action(frame, sess)
        self.assertTrue(decision.approved)
        self.assertEqual(decision.verdict, GuardVerdictCode.APPROVED)
        self.assertEqual(decision.total_units, 2)
        self.assertEqual(decision.target_district, "harbor_chem")

    def test_plan_upgrade_invalidates_stale_uncommitted_dispatch(self) -> None:
        sess = self.ledger.register_session("INC-G4", "s1", "harbor_chem", alarm_grade=4)
        self.ledger.publish_plan_version("v2", min_tier_for_restricted="BRIGADE_COMMANDER")

        stale_sess = self.ledger.get_session("INC-G4", "s1")
        assert stale_sess is not None
        frame_v1 = _make_frame(
            alarm_level=2,
            commander_tier="BATTALION_CHIEF",
            plan_version="v1",
            payload={"vehicles": [{"category": "pumper", "count": 2}]},
        )
        d1 = self.guard.evaluate_action(frame_v1, stale_sess)
        self.assertFalse(d1.approved)
        self.assertEqual(d1.verdict, GuardVerdictCode.STALE_PLAN_EPOCH)

        rebound = self.ledger.rebind_session_to_active_plan("INC-G4", "s1", stale_sess.row_version)
        # Under v2, DETACHMENT_DUTY is no longer enough for heavy_hazmat (raised to BRIGADE_COMMANDER)
        frame_v2_hazmat = _make_frame(
            alarm_level=4,
            commander_tier="DETACHMENT_DUTY",
            plan_version="v2",
            payload={"vehicles": [{"category": "heavy_hazmat", "count": 1}]},
        )
        d2 = self.guard.evaluate_action(frame_v2_hazmat, rebound)
        self.assertFalse(d2.approved)
        self.assertEqual(d2.verdict, GuardVerdictCode.ESCALATION_HAZMAT_DENIED)

    def test_consecutive_escalations_open_circuit_and_require_high_tier_reset(self) -> None:
        sess = self.ledger.register_session("INC-G5", "s1", "east_zone", alarm_grade=4)
        bad_frame = _make_frame(
            alarm_level=4,
            commander_tier="SHIFT_DISPATCHER",
            payload={"vehicles": [{"category": "pumper", "count": 1}]},
        )
        for idx in range(3):
            dec = self.guard.evaluate_action(bad_frame, sess)
            self.assertFalse(dec.approved)
            self.assertEqual(dec.circuit_open, idx == 2)

        self.assertTrue(self.guard.is_circuit_open("INC-G5", "s1"))
        # Even a valid frame is blocked while circuit is latched open
        good_frame = _make_frame(
            alarm_level=1,
            commander_tier="BATTALION_CHIEF",
            payload={"vehicles": [{"category": "pumper", "count": 1}]},
        )
        latched = self.guard.evaluate_action(good_frame, sess)
        self.assertEqual(latched.verdict, GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN)

        # Low tier cannot reset circuit; DETACHMENT_DUTY can
        self.assertFalse(self.guard.reset_circuit("INC-G5", "s1", "BATTALION_CHIEF"))
        self.assertTrue(self.guard.reset_circuit("INC-G5", "s1", "DETACHMENT_DUTY"))
        cleared = self.guard.evaluate_action(good_frame, sess)
        self.assertTrue(cleared.approved)

    def test_fleet_capacity_and_tier_unit_cap_enforced(self) -> None:
        sess = self.ledger.register_session("INC-G6", "s1", "west_oldtown", alarm_grade=4)
        over_cap = _make_frame(
            alarm_level=2,
            commander_tier="STATION_CAPTAIN",
            payload={"vehicles": [{"category": "pumper", "count": 5}]},
        )
        d_cap = self.guard.evaluate_action(over_cap, sess)
        self.assertEqual(d_cap.verdict, GuardVerdictCode.TIER_UNIT_CAP_EXCEEDED)

        over_fleet = _make_frame(
            alarm_level=4,
            commander_tier="DETACHMENT_DUTY",
            payload={"vehicles": [{"category": "heavy_hazmat", "count": 3}]},
        )
        d_fleet = self.guard.evaluate_action(over_fleet, sess)
        self.assertEqual(d_fleet.verdict, GuardVerdictCode.FLEET_CAPACITY_EXCEEDED)


if __name__ == "__main__":
    unittest.main()
