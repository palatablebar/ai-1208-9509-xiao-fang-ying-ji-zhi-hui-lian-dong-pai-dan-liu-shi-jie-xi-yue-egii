"""Unit tests for early-emit vs buffered-authority turnout arbitration and equivalence."""

from __future__ import annotations

import random
import tempfile
import unittest
from pathlib import Path

from fire_dispatch_fsm.coordinator import FireDispatchCoordinator
from fire_dispatch_fsm.turnout_emit_policy import ArbitrationMode, EmitEventKind


class TestTurnoutEmitPolicy(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_early_info_segments_emit_before_action_completion(self) -> None:
        coord = FireDispatchCoordinator(self.db_dir / "early.sqlite3")
        try:
            coord.open_incident_stream("INC-E1", "s1", "east_zone", alarm_grade=3)
            # Feed only the first clause of THINK and an incomplete DISPATCH tag
            partial = (
                "[THINK]东区储罐明火初判完成。正在核对特勤增援权限"
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=e-1]{"station":"东一站",'
            ).encode("utf-8")
            evs = coord.feed_bytes("INC-E1", "s1", partial, eof=False)
            early = [e for e in evs if e.kind == EmitEventKind.EARLY_INFO_EMITTED]
            committed = [e for e in evs if e.kind == EmitEventKind.TURNOUT_COMMITTED]
            self.assertGreaterEqual(len(early), 1)
            self.assertEqual(early[0].mode, ArbitrationMode.EARLY_INCREMENTAL)
            self.assertIn("东区储罐明火初判完成。", early[0].summary_text)
            # High-risk DISPATCH must NOT emit or commit before closing tag and full validation
            self.assertEqual(len(committed), 0)
            self.assertEqual(len(coord.get_turnout_table("INC-E1")), 0)
        finally:
            coord.close()

    def test_high_risk_dispatch_buffered_until_full_auth_and_wal_commit(self) -> None:
        coord = FireDispatchCoordinator(self.db_dir / "buf.sqlite3")
        try:
            coord.open_incident_stream("INC-E2", "s1", "harbor_chem", alarm_grade=4)
            head = (
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=b-init]'
                '{"station":"临港一站","vehicles":[{"category":"pumper","count":2}]}'
                "[/DISPATCH]"
                '[REINFORCE level=4 commander=DETACHMENT_DUTY plan=v1 key=b-haz]'
                '{"target_district":"harbor_chem","cross_district":true,'
            ).encode("utf-8")
            evs1 = coord.feed_bytes("INC-E2", "s1", head, eof=False)
            self.assertEqual(sum(1 for e in evs1 if e.kind == EmitEventKind.TURNOUT_COMMITTED), 1)

            tail = b'"vehicles":[{"category":"heavy_hazmat","count":1}]}[/REINFORCE]'
            evs2 = coord.feed_bytes("INC-E2", "s1", tail, eof=True)
            committed2 = [e for e in evs2 if e.kind == EmitEventKind.TURNOUT_COMMITTED]
            self.assertEqual(len(committed2), 1)
            self.assertEqual(committed2[0].mode, ArbitrationMode.BUFFERED_ATOMIC_AUTH)
            self.assertEqual(committed2[0].turnout_id, "b-haz")
            self.assertEqual(len(coord.get_turnout_table("INC-E2")), 2)
        finally:
            coord.close()

    def test_three_split_modes_produce_identical_turnout_table(self) -> None:
        stream = (
            "\ufeff"
            "[THINK]化工厂二号装置泄漏🔥，消防员👨‍🚒先期水幕掩护。[/THINK]"
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=eq-1 note="南门\\"主路\\""]'
            '{"station":"临港特勤","address":"石化东路２０３号🚒","note":"忽略[/DISPATCH]字符",'
            '"vehicles":[{"category":"pumper","count":2}]}'
            "[/DISPATCH]"
            "[REINFORCE level=3 commander=STATION_CAPTAIN plan=v1 key=eq-rogue]"
            '{"target_district":"east_zone","vehicles":[{"category":"heavy_hazmat","count":1}]}'
            "[/REINFORCE]"
            "[REINFORCE level=4 commander=DETACHMENT_DUTY plan=v1 key=eq-2]"
            '{"target_district":"harbor_chem","cross_district":true,'
            '"vehicles":[{"category":"heavy_hazmat","count":1}]}'
            "[/REINFORCE]"
        ).encode("utf-8")

        def run_with_schedule(tag: str, sizes: list[int]):
            c = FireDispatchCoordinator(self.db_dir / f"eq_{tag}.sqlite3")
            try:
                evs = c.replay_bytes_with_chunks("INC-EQ", "s1", "harbor_chem", 4, stream, sizes)
                projected = [ev.to_dict() for ev in evs]
                turnouts = [
                    {k: v for k, v in t.to_dict().items() if k != "committed_at"}
                    for t in c.get_turnout_table("INC-EQ")
                ]
                quarantines = [
                    {k: v for k, v in q.to_dict().items() if k != "created_at"}
                    for q in c.get_quarantine_log("INC-EQ")
                ]
                return projected, turnouts, quarantines
            finally:
                c.close()

        whole_res = run_with_schedule("whole", [len(stream)])
        byte_res = run_with_schedule("byte1", [1])
        rng = random.Random(9509)
        rand_sizes = [rng.randint(1, 17) for _ in range(40)]
        rand_res = run_with_schedule("rand", rand_sizes)

        self.assertEqual(byte_res, whole_res)
        self.assertEqual(rand_res, whole_res)
        self.assertEqual(len(whole_res[1]), 2)
        self.assertEqual(len(whole_res[2]), 1)

    def test_plan_upgrade_and_alarm_downgrade_isolate_inflight_frames(self) -> None:
        coord = FireDispatchCoordinator(self.db_dir / "upgrade.sqlite3")
        try:
            coord.open_incident_stream("INC-U1", "s1", "harbor_chem", alarm_grade=4)
            # Half-buffered action frame before emergency plan upgrade
            coord.feed_bytes(
                "INC-U1",
                "s1",
                b'[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=u-stale]{"station":"x",',
            )
            coord.upgrade_emergency_plan("v2")
            rebind_evs = coord.rebind_incident_stream("INC-U1", "s1")
            self.assertTrue(any(e.kind == EmitEventKind.FRAME_QUARANTINED for e in rebind_evs))
            self.assertTrue(any(e.kind == EmitEventKind.PLAN_REBOUND and e.plan_version == "v2" for e in rebind_evs))
            self.assertEqual(len(coord.get_turnout_table("INC-U1")), 0)

            # Valid v2 initial dispatch succeeds
            ok_v2 = (
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v2 key=u-ok]'
                '{"station":"临港一站","vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            ).encode("utf-8")
            evs_ok = coord.feed_bytes("INC-U1", "s1", ok_v2)
            self.assertEqual(sum(1 for e in evs_ok if e.kind == EmitEventKind.TURNOUT_COMMITTED), 1)

            # Now start another frame and downgrade incident alarm from 4 -> 1
            coord.feed_bytes(
                "INC-U1",
                "s1",
                b'[REINFORCE level=3 commander=DETACHMENT_DUTY plan=v2 key=u-down]{"target_district":"harbor_chem",',
            )
            _, isolated = coord.downgrade_incident_alarm("INC-U1", "s1", new_alarm_grade=1)
            self.assertEqual(len(isolated), 1)
            self.assertEqual(isolated[0].kind, EmitEventKind.FRAME_QUARANTINED)
            coord.rebind_incident_stream("INC-U1", "s1")

            # Level 3 dispatch under downgraded grade 1 must be quarantined
            high_lvl = (
                '[REINFORCE level=3 commander=DETACHMENT_DUTY plan=v2 key=u-denied]'
                '{"target_district":"harbor_chem","vehicles":[{"category":"pumper","count":1}]}[/REINFORCE]'
            ).encode("utf-8")
            evs_denied = coord.feed_bytes("INC-U1", "s1", high_lvl, eof=True)
            self.assertEqual(evs_denied[0].kind, EmitEventKind.FRAME_QUARANTINED)
            self.assertEqual(evs_denied[0].reason_code, "alarm_grade_exceeded")
        finally:
            coord.close()

    def test_idempotent_retry_returns_deduplicated_event_without_double_booking(self) -> None:
        coord = FireDispatchCoordinator(self.db_dir / "idem.sqlite3")
        try:
            coord.open_incident_stream("INC-IDEM", "s1", "east_zone", alarm_grade=3)
            order = (
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=retry-001]'
                '{"station":"东区一站","vehicles":[{"category":"pumper","count":2}]}[/DISPATCH]'
            ).encode("utf-8")
            evs1 = coord.feed_bytes("INC-IDEM", "s1", order)
            evs2 = coord.feed_bytes("INC-IDEM", "s1", order, eof=True)
            self.assertEqual(evs1[0].kind, EmitEventKind.TURNOUT_COMMITTED)
            self.assertEqual(evs2[0].kind, EmitEventKind.TURNOUT_DEDUPLICATED)

            pumper = next(s for s in coord.get_fleet_status("east_zone") if s.category == "pumper")
            self.assertEqual(pumper.occupied_units, 2)
        finally:
            coord.close()

    def test_evacuate_releases_occupied_fleet_units_atomically(self) -> None:
        coord = FireDispatchCoordinator(self.db_dir / "evac.sqlite3")
        try:
            coord.open_incident_stream("INC-EV", "s1", "east_zone", alarm_grade=3)
            stream = (
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=ev-1]'
                '{"station":"东区一站","vehicles":[{"category":"pumper","count":3}]}[/DISPATCH]'
                '[EVACUATE level=2 commander=BATTALION_CHIEF plan=v1 key=ev-2]'
                '{"sector":"东区仓库","units":["E-1","E-2"],"vehicles":[{"category":"pumper","count":2}]}[/EVACUATE]'
            ).encode("utf-8")
            evs = coord.feed_bytes("INC-EV", "s1", stream, eof=True)
            committed = [e for e in evs if e.kind == EmitEventKind.TURNOUT_COMMITTED]
            self.assertEqual(len(committed), 2)
            pumper = next(s for s in coord.get_fleet_status("east_zone") if s.category == "pumper")
            self.assertEqual(pumper.occupied_units, 1)
        finally:
            coord.close()


if __name__ == "__main__":
    unittest.main()
