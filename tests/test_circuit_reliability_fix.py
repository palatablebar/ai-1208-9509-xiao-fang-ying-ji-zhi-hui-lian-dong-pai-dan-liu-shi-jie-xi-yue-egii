"""Regression tests for cumulative durable circuit counting and full-hit rejection records.

Covers the issue requirements:
- escalation trips accumulate per session and only grow on 越级 (approvals do not reset);
- three trips open the breaker and only DETACHMENT_DUTY+ resets the original session;
- counter/latch survive a process restart via SQLite WAL and reset also persists;
- one frame with several violations keeps every hit and the original alarm level;
- cross-district hazmat is not masked by an earlier low-risk cause;
- illegal alarm grades are rejected with the raw value preserved (never downgraded to 1);
- chunked and whole-package processing stay equivalent for the fixed pipelines.
"""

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
from fire_dispatch_fsm.coordinator import FireDispatchCoordinator
from fire_dispatch_fsm.incident_action_fsm import OperationalPhase, ParsedActionFrame
from fire_dispatch_fsm.turnout_emit_policy import EmitEventKind


def _guard_frame(
    *,
    alarm_level: int = 2,
    commander_tier: str = "STATION_CAPTAIN",
    payload: dict | None = None,
    attributes: dict[str, str] | None = None,
    alarm_level_raw: str = "",
    target_phase: OperationalPhase = OperationalPhase.INITIAL,
    tag_name: str = "DISPATCH",
) -> ParsedActionFrame:
    body = payload or {"vehicles": [{"category": "pumper", "count": 2}]}
    return ParsedActionFrame(
        tag_name=tag_name,
        target_phase=target_phase,
        alarm_level=alarm_level,
        alarm_level_raw=alarm_level_raw,
        commander_tier=commander_tier,
        plan_version="v1",
        idempotency_key="k-guard-regression",
        attributes=attributes or {},
        payload=body,
        raw_payload="{}",
        char_start=0,
        char_end=30,
        nesting_depth=2,
    )


class TestCumulativeCountNeverResetByApproval(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = CommandWalLedger(Path(self._tmp.name) / "guard.sqlite3")
        self.guard = AuthorityTierGuard(
            self.ledger, AuthorityGuardConfig(circuit_trip_threshold=3)
        )
        self.session = self.ledger.register_session(
            "INC-CUM", "s1", "east_zone", alarm_grade=4
        )

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_two_skips_sandwiched_by_normal_approval_still_trips_at_third(self) -> None:
        skip = _guard_frame(
            alarm_level=4,
            commander_tier="SHIFT_DISPATCHER",
            payload={"vehicles": [{"category": "pumper", "count": 1}]},
        )
        normal = _guard_frame(
            alarm_level=1,
            commander_tier="BATTALION_CHIEF",
            payload={"vehicles": [{"category": "pumper", "count": 1}]},
        )

        d1 = self.guard.evaluate_action(skip, self.session)
        self.assertFalse(d1.approved)
        self.assertEqual(self.guard.get_trip_count("INC-CUM", "s1"), 1)

        d2 = self.guard.evaluate_action(skip, self.session)
        self.assertFalse(d2.approved)
        self.assertEqual(self.guard.get_trip_count("INC-CUM", "s1"), 2)

        approved = self.guard.evaluate_action(normal, self.session)
        self.assertTrue(approved.approved)
        # Ordinary approval must NOT clear the cumulative escalation count.
        self.assertEqual(self.guard.get_trip_count("INC-CUM", "s1"), 2)
        self.assertFalse(self.guard.is_circuit_open("INC-CUM", "s1"))

        d3 = self.guard.evaluate_action(skip, self.session)
        self.assertFalse(d3.approved)
        self.assertTrue(d3.circuit_open)
        self.assertEqual(d3.verdict, GuardVerdictCode.AUTHORITY_LEVEL_EXCEEDED)
        self.assertEqual(self.guard.get_trip_count("INC-CUM", "s1"), 3)
        self.assertTrue(self.guard.is_circuit_open("INC-CUM", "s1"))

        latched = self.guard.evaluate_action(normal, self.session)
        self.assertEqual(latched.verdict, GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN)

    def test_only_detachment_plus_can_reset_original_session(self) -> None:
        skip = _guard_frame(
            alarm_level=4,
            commander_tier="SHIFT_DISPATCHER",
            payload={"vehicles": [{"category": "pumper", "count": 1}]},
        )
        for _ in range(3):
            self.guard.evaluate_action(skip, self.session)
        self.assertTrue(self.guard.is_circuit_open("INC-CUM", "s1"))

        self.assertFalse(self.guard.reset_circuit("INC-CUM", "s1", "BATTALION_CHIEF"))
        self.assertTrue(self.guard.is_circuit_open("INC-CUM", "s1"))
        self.assertFalse(
            self.guard.reset_circuit("INC-CUM", "s1", "SERGEANT_AT_ARMS")
        )
        self.assertTrue(self.guard.reset_circuit("INC-CUM", "s1", "DETACHMENT_DUTY"))
        self.assertEqual(self.guard.get_trip_count("INC-CUM", "s1"), 0)
        self.assertFalse(self.guard.is_circuit_open("INC-CUM", "s1"))

        good = self.guard.evaluate_action(
            _guard_frame(
                alarm_level=1,
                commander_tier="BATTALION_CHIEF",
                payload={"vehicles": [{"category": "pumper", "count": 1}]},
            ),
            self.session,
        )
        self.assertTrue(good.approved)


class TestCircuitStatePersistsAcrossRestart(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "circuit.sqlite3"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _new_guard(self) -> tuple[CommandWalLedger, AuthorityTierGuard]:
        ledger = CommandWalLedger(self.db_path)
        guard = AuthorityTierGuard(
            ledger, AuthorityGuardConfig(circuit_trip_threshold=3)
        )
        return ledger, guard

    def test_latch_count_and_reset_survive_new_process(self) -> None:
        ledger, guard = self._new_guard()
        try:
            session = ledger.register_session(
                "INC-REST", "s1", "east_zone", alarm_grade=4
            )
            skip = _guard_frame(
                alarm_level=4,
                commander_tier="SHIFT_DISPATCHER",
                payload={"vehicles": [{"category": "pumper", "count": 1}]},
            )
            for idx in range(3):
                decision = guard.evaluate_action(skip, session)
                self.assertFalse(decision.approved)
                self.assertEqual(decision.circuit_open, idx == 2)
            self.assertEqual(guard.get_trip_count("INC-REST", "s1"), 3)
            self.assertTrue(guard.is_circuit_open("INC-REST", "s1"))
            # Session lifecycle mirror is persisted as circuit_open.
            self.assertEqual(
                ledger.get_session("INC-REST", "s1").status.value, "circuit_open"
            )
        finally:
            ledger.close()

        # Simulate process restart: fresh ledger connection + fresh guard.
        ledger2, guard2 = self._new_guard()
        try:
            self.assertTrue(guard2.is_circuit_open("INC-REST", "s1"))
            self.assertEqual(guard2.get_trip_count("INC-REST", "s1"), 3)
            session2 = ledger2.get_session("INC-REST", "s1")
            self.assertIsNotNone(session2)

            good = _guard_frame(
                alarm_level=1,
                commander_tier="BATTALION_CHIEF",
                payload={"vehicles": [{"category": "pumper", "count": 1}]},
            )
            blocked = guard2.evaluate_action(good, session2)  # type: ignore[arg-type]
            self.assertEqual(blocked.verdict, GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN)

            self.assertFalse(
                guard2.reset_circuit("INC-REST", "s1", "STATION_CAPTAIN")
            )
            self.assertTrue(
                guard2.reset_circuit("INC-REST", "s1", "DETACHMENT_DUTY")
            )
            self.assertEqual(guard2.get_trip_count("INC-REST", "s1"), 0)
            self.assertFalse(guard2.is_circuit_open("INC-REST", "s1"))
            self.assertEqual(
                ledger2.get_session("INC-REST", "s1").status.value, "active"
            )
            cleared = guard2.evaluate_action(good, ledger2.get_session("INC-REST", "s1"))  # type: ignore[arg-type]
            self.assertTrue(cleared.approved)
        finally:
            ledger2.close()

        # Reset itself is durable across another restart.
        ledger3, guard3 = self._new_guard()
        try:
            self.assertFalse(guard3.is_circuit_open("INC-REST", "s1"))
            self.assertEqual(guard3.get_trip_count("INC-REST", "s1"), 0)
        finally:
            ledger3.close()

    def test_coordinator_restart_resumes_session_and_reset_allows_commit(self) -> None:
        coord1 = FireDispatchCoordinator(self.db_path)
        try:
            coord1.open_incident_stream("INC-E2E", "cmd", "harbor_chem", 4)
            raw = (
                "[DISPATCH level=2 commander=SHIFT_DISPATCHER plan=v1 key=e2e-skip-1]"
                '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
                "[DISPATCH level=2 commander=SHIFT_DISPATCHER plan=v1 key=e2e-skip-2]"
                '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
                "[DISPATCH level=2 commander=SHIFT_DISPATCHER plan=v1 key=e2e-skip-3]"
                '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
            ).encode("utf-8")
            events = coord1.feed_bytes("INC-E2E", "cmd", raw, eof=True)
            quarantined = [
                e for e in events if e.kind == EmitEventKind.FRAME_QUARANTINED
            ]
            self.assertEqual(len(quarantined), 3)
            self.assertTrue(coord1.guard.is_circuit_open("INC-E2E", "cmd"))
        finally:
            coord1.close()

        coord2 = FireDispatchCoordinator(self.db_path)
        try:
            coord2.open_incident_stream("INC-E2E", "cmd", "harbor_chem", 4)
            self.assertTrue(coord2.guard.is_circuit_open("INC-E2E", "cmd"))

            blocked_raw = (
                '[DISPATCH level=1 commander=BATTALION_CHIEF plan=v1 key=e2e-blocked]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            ).encode("utf-8")
            blocked_events = coord2.feed_bytes(
                "INC-E2E", "cmd", blocked_raw, eof=True
            )
            blocked_q = [
                e for e in blocked_events if e.kind == EmitEventKind.FRAME_QUARANTINED
            ]
            self.assertEqual(len(blocked_q), 1)
            self.assertEqual(
                blocked_q[0].reason_code, GuardVerdictCode.AUTHORITY_CIRCUIT_OPEN.value
            )

            # Detachment confirms risk released -> restore in the original session.
            self.assertTrue(
                coord2.reset_authority_circuit("INC-E2E", "cmd", "DETACHMENT_DUTY")
            )
            ok_raw = (
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=e2e-resumed]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            ).encode("utf-8")
            ok_events = coord2.feed_bytes("INC-E2E", "cmd", ok_raw, eof=True)
            committed = [
                e for e in ok_events if e.kind == EmitEventKind.TURNOUT_COMMITTED
            ]
            self.assertEqual(len(committed), 1)
            self.assertEqual(committed[0].turnout_id, "e2e-resumed")
        finally:
            coord2.close()

        coord3 = FireDispatchCoordinator(self.db_path)
        try:
            coord3.open_incident_stream("INC-E2E", "cmd", "harbor_chem", 4)
            self.assertFalse(coord3.guard.is_circuit_open("INC-E2E", "cmd"))
            self.assertEqual(coord3.guard.get_trip_count("INC-E2E", "cmd"), 0)
            self.assertEqual(len(coord3.get_turnout_table("INC-E2E")), 1)
        finally:
            coord3.close()


class TestMultiHitRejectionKeepsAllCausesAndOriginalLevel(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.coord = FireDispatchCoordinator(
            Path(self._tmp.name) / "multi.sqlite3"
        )

    def tearDown(self) -> None:
        self.coord.close()
        self._tmp.cleanup()

    def test_cross_district_hazmat_kept_alongside_low_grade_first_cause(self) -> None:
        # Incident grade 1 makes the grade-ceiling check the FIRST failure for a
        # level-2 frame; the frame simultaneously carries cross-district heavy
        # hazmat and an over-cap unit manifest. A compliant level-1 initial
        # dispatch first advances the FSM to INITIAL so the REINFORCE reaches the
        # authority guard (IDLE -> REINFORCE is an illegal phase transition).
        self.coord.open_incident_stream(
            "INC-MH", "s1", "east_zone", alarm_grade=1
        )
        warmup = (
            '[DISPATCH level=1 commander=SHIFT_DISPATCHER plan=v1 key=mh-warmup-1]'
            '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
        ).encode("utf-8")
        self.coord.feed_bytes("INC-MH", "s1", warmup, eof=False)
        raw = (
            '[REINFORCE level=2 commander=STATION_CAPTAIN plan=v1 key=mh-all-1'
            ' kind=cross_district district=harbor_chem]'
            '{"target_district":"harbor_chem","cross_district":true,'
            '"vehicles":[{"category":"heavy_hazmat","count":1},'
            '{"category":"pumper","count":5}]}[/REINFORCE]'
        ).encode("utf-8")
        events = self.coord.feed_bytes("INC-MH", "s1", raw, eof=True)
        q_events = [
            e for e in events if e.kind == EmitEventKind.FRAME_QUARANTINED
        ]
        self.assertEqual(len(q_events), 1)
        event = q_events[0]

        codes = list(event.payload["hit_codes"])
        self.assertEqual(
            codes[0], GuardVerdictCode.ALARM_GRADE_EXCEEDED.value,
            "primary verdict must remain the first validation cause",
        )
        self.assertIn(GuardVerdictCode.ALARM_GRADE_EXCEEDED.value, codes)
        self.assertIn(GuardVerdictCode.ESCALATION_HAZMAT_DENIED.value, codes)
        self.assertIn(
            GuardVerdictCode.ESCALATION_CROSS_DISTRICT_DENIED.value, codes
        )
        self.assertIn(GuardVerdictCode.TIER_UNIT_CAP_EXCEEDED.value, codes)
        self.assertEqual(event.payload["raw_alarm_level"], "2")
        self.assertTrue(event.payload["is_cross_district"])

        records = self.coord.get_quarantine_log("INC-MH")
        self.assertEqual(len(records), 1)
        meta = records[0].metadata
        self.assertEqual(records[0].reason_code, "alarm_grade_exceeded")
        self.assertIn("escalation_hazmat_denied", meta["hit_codes"])
        self.assertIn("escalation_cross_district_denied", meta["hit_codes"])
        self.assertIn("tier_unit_cap_exceeded", meta["hit_codes"])
        self.assertEqual(meta["raw_alarm_level"], "2")
        self.assertEqual(meta["original_level"], "2")
        self.assertEqual(
            [hit["code"] for hit in meta["all_hits"]], meta["hit_codes"]
        )
        hazmat_hit = next(
            h for h in meta["all_hits"]
            if h["code"] == "escalation_hazmat_denied"
        )
        self.assertIn("heavy_hazmat", hazmat_hit["metadata"]["restricted_units"])

        # The violating frame is rejected and never committed; only the warm-up
        # initial dispatch is on the turnout table. The multi-hit frame contributes
        # exactly one cumulative trip (one offending frame), not one per hit.
        self.assertEqual(
            [t.idempotency_key for t in self.coord.get_turnout_table("INC-MH")],
            ["mh-warmup-1"],
        )
        self.assertEqual(self.coord.guard.get_trip_count("INC-MH", "s1"), 1)
        self.assertFalse(self.coord.guard.is_circuit_open("INC-MH", "s1"))

    def test_direct_guard_decision_carries_structured_hits(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        ledger = CommandWalLedger(Path(tmp.name) / "mh-direct.sqlite3")
        self.addCleanup(ledger.close)
        guard = AuthorityTierGuard(ledger)
        session = ledger.register_session("INC-MD", "s1", "east_zone", 4)
        frame = _guard_frame(
            tag_name="REINFORCE",
            target_phase=OperationalPhase.REINFORCE,
            alarm_level=2,
            commander_tier="STATION_CAPTAIN",
            payload={
                "target_district": "harbor_chem",
                "cross_district": True,
                "vehicles": [{"category": "heavy_hazmat", "count": 1}],
            },
        )
        decision = guard.evaluate_action(frame, session)
        self.assertFalse(decision.approved)
        codes = decision.hit_codes
        self.assertIn("escalation_hazmat_denied", codes)
        self.assertIn("escalation_cross_district_denied", codes)
        self.assertEqual(len(decision.hits), len(codes))
        self.assertEqual(decision.verdict.value, codes[0])
        as_dict = decision.to_dict()
        self.assertEqual([h["code"] for h in as_dict["hits"]], list(codes))


class TestIllegalAlarmLevelRejectedWithOriginal(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.coord = FireDispatchCoordinator(
            Path(self._tmp.name) / "level.sqlite3"
        )
        self.coord.open_incident_stream("INC-LVL", "s1", "east_zone", 4)

    def tearDown(self) -> None:
        self.coord.close()
        self._tmp.cleanup()

    def _feed_attribute_level(self, level_text: str, key: str) -> list:
        raw = (
            f"[DISPATCH level={level_text} commander=BATTALION_CHIEF "
            f"plan=v1 key={key}]"
            '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
        ).encode("utf-8")
        return self.coord.feed_bytes("INC-LVL", "s1", raw, eof=True)

    def test_non_numeric_level_is_rejected_not_coerced_to_lowest(self) -> None:
        events = self._feed_attribute_level("abc", "lvl-text")
        q = [e for e in events if e.kind == EmitEventKind.FRAME_QUARANTINED]
        self.assertEqual(len(q), 1)
        self.assertEqual(q[0].reason_code, GuardVerdictCode.INVALID_ALARM_LEVEL.value)
        self.assertEqual(q[0].payload["raw_alarm_level"], "abc")

        records = self.coord.get_quarantine_log("INC-LVL")
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0].reason_code, "invalid_alarm_level")
        self.assertEqual(records[0].metadata["raw_alarm_level"], "abc")
        self.assertEqual(records[0].metadata["original_level"], "abc")
        self.assertIn("invalid_alarm_level", records[0].metadata["hit_codes"])
        self.assertEqual(self.coord.get_turnout_table("INC-LVL"), [])
        # Illegal grade is a validity rejection, not a 越级 trip.
        self.assertEqual(self.coord.guard.get_trip_count("INC-LVL", "s1"), 0)
        self.assertFalse(self.coord.guard.is_circuit_open("INC-LVL", "s1"))

    def test_out_of_range_and_decimal_levels_preserve_raw(self) -> None:
        cases = [("9", "9"), ("0", "0"), ("-1", "-1"), ("3.5", "3.5")]
        for idx, (raw_text, expected) in enumerate(cases):
            events = self._feed_attribute_level(raw_text, f"lvl-range-{idx}")
            q = [e for e in events if e.kind == EmitEventKind.FRAME_QUARANTINED]
            self.assertEqual(len(q), 1, msg=f"level={raw_text} should be rejected")
            self.assertEqual(q[0].reason_code, "invalid_alarm_level", msg=raw_text)
            self.assertEqual(q[0].payload["raw_alarm_level"], expected, msg=raw_text)

        records = self.coord.get_quarantine_log("INC-LVL")
        self.assertEqual(len(records), len(cases))
        self.assertEqual(
            [r.metadata["raw_alarm_level"] for r in records],
            [expected for _, expected in cases],
        )
        self.assertEqual(self.coord.get_turnout_table("INC-LVL"), [])
        # Four illegal grades must not accumulate circuit trips.
        self.assertEqual(self.coord.guard.get_trip_count("INC-LVL", "s1"), 0)
        self.assertFalse(self.coord.guard.is_circuit_open("INC-LVL", "s1"))

    def test_payload_numeric_out_of_range_level_also_rejected(self) -> None:
        raw = (
            '[DISPATCH commander=BRIGADE_COMMANDER plan=v1 key=lvl-payload-9]'
            '{"alarm_level":9,"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
        ).encode("utf-8")
        events = self.coord.feed_bytes("INC-LVL", "s1", raw, eof=True)
        q = [e for e in events if e.kind == EmitEventKind.FRAME_QUARANTINED]
        self.assertEqual(len(q), 1)
        self.assertEqual(q[0].reason_code, "invalid_alarm_level")
        self.assertEqual(q[0].payload["raw_alarm_level"], "9")
        self.assertEqual(self.coord.get_turnout_table("INC-LVL"), [])


class TestChunkedAndWholeEquivalenceForFixedStreams(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _rich_stream(self) -> bytes:
        return (
            "﻿[THINK]跨区危化、非法等级与累计熔断对抗回放🔥[/THINK]"
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=eq-ok-1]'
            '{"station":"东区一站","vehicles":[{"category":"pumper","count":2}]}[/DISPATCH]'
            '[REINFORCE level=2 commander=STATION_CAPTAIN plan=v1 key=eq-mh-2]'
            '{"target_district":"harbor_chem","cross_district":true,'
            '"vehicles":[{"category":"heavy_hazmat","count":1},{"category":"pumper","count":5}]}'
            '[/REINFORCE]'
            '[DISPATCH level=abc commander=BATTALION_CHIEF plan=v1 key=eq-bad-3]'
            '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            '[DISPATCH level=4 commander=SHIFT_DISPATCHER plan=v1 key=eq-skip-4]'
            '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            '[DISPATCH level=4 commander=SHIFT_DISPATCHER plan=v1 key=eq-skip-5]'
            '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            '[DISPATCH level=4 commander=SHIFT_DISPATCHER plan=v1 key=eq-skip-6]'
            '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
        ).encode("utf-8")

    def _run_mode(self, name: str, sizes: list[int]) -> tuple[list[tuple], list[tuple]]:
        coord = FireDispatchCoordinator(self.tmp / f"eq-{name}.sqlite3")
        try:
            events = coord.replay_bytes_with_chunks(
                "INC-EQ", "s1", "east_zone", 4, self._rich_stream(), sizes
            )
            projection = [
                (
                    e.kind.value,
                    e.reason_code,
                    e.turnout_id,
                    e.quarantine_id,
                    tuple(e.payload.get("hit_codes", ())),
                    e.payload.get("raw_alarm_level", ""),
                    bool(e.payload.get("circuit_open", False)),
                )
                for e in events
            ]
            records = [
                (
                    r.reason_code,
                    tuple(r.metadata.get("hit_codes", ())),
                    r.metadata.get("raw_alarm_level", ""),
                )
                for r in coord.get_quarantine_log("INC-EQ")
            ]
            committed = [t.idempotency_key for t in coord.get_turnout_table("INC-EQ")]
            return projection, records + [("__committed__", tuple(committed), "")]
        finally:
            coord.close()

    def test_byte_and_random_chunks_match_whole_package(self) -> None:
        whole_events, whole_log = self._run_mode("whole", [len(self._rich_stream())])
        byte_events, byte_log = self._run_mode("byte1", [1])
        chunk_events, chunk_log = self._run_mode("slices", [3, 7, 13, 47])

        self.assertEqual(byte_events, whole_events)
        self.assertEqual(chunk_events, whole_events)
        self.assertEqual(byte_log, whole_log)
        self.assertEqual(chunk_log, whole_log)

        # Sanity-check the fixed semantics actually occur in the canonical run.
        reason_codes = [row[0] for row in whole_log if row[0] != "__committed__"]
        self.assertIn("escalation_hazmat_denied", reason_codes)
        self.assertIn("invalid_alarm_level", reason_codes)
        self.assertIn("authority_circuit_open", reason_codes)
        committed = next(row[1] for row in whole_log if row[0] == "__committed__")
        self.assertEqual(committed, ("eq-ok-1",))


class TestSandwichBypassThroughStreamingPipeline(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.coord = FireDispatchCoordinator(Path(self._tmp.name) / "sandwich.sqlite3")
        self.coord.open_incident_stream("INC-SW", "s1", "east_zone", 4)

    def tearDown(self) -> None:
        self.coord.close()
        self._tmp.cleanup()

    def test_two_skips_with_normal_dispatches_still_break_at_third_skip(self) -> None:
        frame_templates = [
            (
                "sw-skip-1",
                '[DISPATCH level=4 commander=SHIFT_DISPATCHER plan=v1 key={key}]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]',
            ),
            (
                "sw-ok-1",
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key={key}]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]',
            ),
            (
                "sw-skip-2",
                '[REINFORCE level=3 commander=STATION_CAPTAIN plan=v1 key={key}]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/REINFORCE]',
            ),
            (
                "sw-ok-2",
                '[DISPATCH level=1 commander=BATTALION_CHIEF plan=v1 key={key}]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]',
            ),
            (
                "sw-skip-3",
                '[DISPATCH level=4 commander=SHIFT_DISPATCHER plan=v1 key={key}]'
                '{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]',
            ),
        ]
        stream = "".join(
            template.replace("{key}", key) for key, template in frame_templates
        ).encode("utf-8")
        all_events = []
        # Feed the whole interleaved stream in tiny 5-byte slices.
        for pos in range(0, len(stream), 5):
            all_events.extend(
                self.coord.feed_bytes(
                    "INC-SW",
                    "s1",
                    stream[pos : pos + 5],
                    eof=(pos + 5 >= len(stream)),
                )
            )

        committed = [
            e.turnout_id for e in all_events if e.kind == EmitEventKind.TURNOUT_COMMITTED
        ]
        self.assertEqual(committed, ["sw-ok-1", "sw-ok-2"])
        quarantined = [
            e for e in all_events if e.kind == EmitEventKind.FRAME_QUARANTINED
        ]
        self.assertEqual(len(quarantined), 3)
        self.assertEqual(
            [e.reason_code for e in quarantined],
            ["authority_level_exceeded"] * 3,
        )
        # The third skip is the frame that latches the breaker.
        self.assertTrue(quarantined[-1].payload["circuit_open"])
        self.assertTrue(self.coord.guard.is_circuit_open("INC-SW", "s1"))
        self.assertEqual(self.coord.guard.get_trip_count("INC-SW", "s1"), 3)
        records = self.coord.get_quarantine_log("INC-SW")
        self.assertEqual(len(records), 3)


if __name__ == "__main__":
    unittest.main()
