"""Unit tests for the SQLite WAL command ledger subpackage."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fire_dispatch_fsm.command_wal_ledger import (
    CommandWalLedger,
    FleetShortageError,
    IdempotencyConflictError,
    QuarantineAuditRecord,
    SessionLifecycle,
    StaleStateVersionError,
    TurnoutCommitRequest,
)


class TestCommandWalLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "ledger.sqlite3"
        self.ledger = CommandWalLedger(self.db_path)

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_wal_journal_mode_and_default_plan_seeded(self) -> None:
        self.assertEqual(self.ledger.get_journal_mode(), "wal")
        plan = self.ledger.get_active_plan()
        self.assertEqual(plan.plan_version, "v1")
        self.assertEqual(plan.epoch, 1)
        self.assertIn("heavy_hazmat", plan.restricted_categories)
        slots = self.ledger.list_fleet_slots("harbor_chem")
        self.assertTrue(any(s.category == "heavy_hazmat" and s.available_units == 3 for s in slots))

    def test_optimistic_lock_rejects_stale_row_version_overwrite(self) -> None:
        sess = self.ledger.register_session("INC-LOCK-1", "s1", "east_zone", alarm_grade=3)
        self.assertEqual(sess.row_version, 1)

        updated = self.ledger.advance_session_watermark(
            "INC-LOCK-1",
            "s1",
            expected_row_version=1,
            byte_watermark=128,
            char_watermark=90,
            fsm_phase="ASSESS",
        )
        self.assertEqual(updated.row_version, 2)
        self.assertEqual(updated.byte_watermark, 128)

        with self.assertRaises(StaleStateVersionError) as ctx:
            self.ledger.advance_session_watermark(
                "INC-LOCK-1",
                "s1",
                expected_row_version=1,
                byte_watermark=64,
                char_watermark=40,
                fsm_phase="IDLE",
            )
        self.assertEqual(ctx.exception.expected_version, 1)
        self.assertEqual(ctx.exception.actual_version, 2)

        latest = self.ledger.get_session("INC-LOCK-1", "s1")
        assert latest is not None
        self.assertEqual(latest.byte_watermark, 128)
        self.assertEqual(latest.fsm_phase, "ASSESS")

    def test_atomic_commit_reserves_fleet_and_deduplicates_idempotency_key(self) -> None:
        sess = self.ledger.register_session("INC-COM-1", "s1", "east_zone", alarm_grade=3)
        req = TurnoutCommitRequest(
            idempotency_key="idem-east-01",
            incident_id="INC-COM-1",
            stream_id="s1",
            district="east_zone",
            plan_version="v1",
            plan_epoch=1,
            expected_row_version=sess.row_version,
            action_kind="INITIAL",
            alarm_level=2,
            commander_tier="BATTALION_CHIEF",
            vehicle_requests=(("pumper", 2), ("water_tanker", 1)),
            payload={"station": "东区一站", "vehicles": [{"category": "pumper", "count": 2}]},
            char_start=10,
            char_end=110,
            next_byte_watermark=140,
            next_char_watermark=110,
            next_fsm_phase="INITIAL",
        )
        first = self.ledger.commit_turnout_atomic(req)
        self.assertFalse(first.deduplicated)
        self.assertEqual(first.new_row_version, 2)

        slots = {s.category: s for s in self.ledger.list_fleet_slots("east_zone")}
        self.assertEqual(slots["pumper"].occupied_units, 2)
        self.assertEqual(slots["water_tanker"].occupied_units, 1)

        # Retry identical idempotency key returns deduplicated record without reserving again
        second = self.ledger.commit_turnout_atomic(req)
        self.assertTrue(second.deduplicated)
        self.assertEqual(second.payload_sha256, first.payload_sha256)
        slots_after = {s.category: s for s in self.ledger.list_fleet_slots("east_zone")}
        self.assertEqual(slots_after["pumper"].occupied_units, 2)

    def test_idempotency_key_conflict_on_mutated_payload_rejected(self) -> None:
        sess = self.ledger.register_session("INC-CON-1", "s1", "east_zone", alarm_grade=2)
        req1 = TurnoutCommitRequest(
            idempotency_key="idem-conflict-01",
            incident_id="INC-CON-1",
            stream_id="s1",
            district="east_zone",
            plan_version="v1",
            plan_epoch=1,
            expected_row_version=sess.row_version,
            action_kind="INITIAL",
            alarm_level=2,
            commander_tier="STATION_CAPTAIN",
            vehicle_requests=(("pumper", 1),),
            payload={"station": "A", "count": 1},
            char_start=0,
            char_end=40,
            next_byte_watermark=40,
            next_char_watermark=40,
            next_fsm_phase="INITIAL",
        )
        self.ledger.commit_turnout_atomic(req1)

        req2 = TurnoutCommitRequest(
            idempotency_key="idem-conflict-01",
            incident_id="INC-CON-1",
            stream_id="s1",
            district="east_zone",
            plan_version="v1",
            plan_epoch=1,
            expected_row_version=2,
            action_kind="INITIAL",
            alarm_level=2,
            commander_tier="STATION_CAPTAIN",
            vehicle_requests=(("pumper", 2),),
            payload={"station": "B", "count": 2},
            char_start=41,
            char_end=80,
            next_byte_watermark=80,
            next_char_watermark=80,
            next_fsm_phase="INITIAL",
        )
        with self.assertRaises(IdempotencyConflictError):
            self.ledger.commit_turnout_atomic(req2)

    def test_plan_version_upgrade_increments_epoch_and_marks_sessions_stale(self) -> None:
        sess = self.ledger.register_session("INC-UP-1", "s1", "harbor_chem", alarm_grade=4)
        self.assertEqual(sess.bound_epoch, 1)

        plan2 = self.ledger.publish_plan_version("v2", min_tier_for_restricted="BRIGADE_COMMANDER")
        self.assertEqual(plan2.plan_version, "v2")
        self.assertEqual(plan2.epoch, 2)

        stale_sess = self.ledger.get_session("INC-UP-1", "s1")
        assert stale_sess is not None
        self.assertEqual(stale_sess.status, SessionLifecycle.STALE_REBIND_REQUIRED)

        rebound = self.ledger.rebind_session_to_active_plan("INC-UP-1", "s1", stale_sess.row_version)
        self.assertEqual(rebound.bound_plan_version, "v2")
        self.assertEqual(rebound.bound_epoch, 2)
        self.assertEqual(rebound.status, SessionLifecycle.ACTIVE)

    def test_alarm_downgrade_marks_session_rebind_required_and_fleet_shortage_rolls_back(self) -> None:
        sess = self.ledger.register_session("INC-DOWN-1", "s1", "west_oldtown", alarm_grade=3)
        downgraded = self.ledger.update_alarm_grade("INC-DOWN-1", "s1", 1, sess.row_version)
        self.assertEqual(downgraded.alarm_grade, 1)
        self.assertEqual(downgraded.status, SessionLifecycle.STALE_REBIND_REQUIRED)

        rebound = self.ledger.rebind_session_to_active_plan("INC-DOWN-1", "s1", downgraded.row_version)
        req = TurnoutCommitRequest(
            idempotency_key="idem-short-1",
            incident_id="INC-DOWN-1",
            stream_id="s1",
            district="west_oldtown",
            plan_version="v1",
            plan_epoch=1,
            expected_row_version=rebound.row_version,
            action_kind="INITIAL",
            alarm_level=1,
            commander_tier="DETACHMENT_DUTY",
            vehicle_requests=(("heavy_hazmat", 5),),
            payload={"vehicles": [{"category": "heavy_hazmat", "count": 5}]},
            char_start=0,
            char_end=50,
            next_byte_watermark=50,
            next_char_watermark=50,
            next_fsm_phase="INITIAL",
        )
        with self.assertRaises(FleetShortageError):
            self.ledger.commit_turnout_atomic(req)

        audit = self.ledger.record_quarantine(
            QuarantineAuditRecord(
                record_id="qrn-test-01",
                incident_id="INC-DOWN-1",
                stream_id="s1",
                reason_code="fleet_shortage",
                detail="not enough heavy_hazmat",
                plan_version="v1",
                plan_epoch=1,
                byte_offset=50,
                char_start=0,
                char_end=50,
                raw_excerpt="{}",
            )
        )
        self.assertEqual(audit.record_id, "qrn-test-01")
        self.assertEqual(len(self.ledger.list_quarantines("INC-DOWN-1")), 1)


if __name__ == "__main__":
    unittest.main()
