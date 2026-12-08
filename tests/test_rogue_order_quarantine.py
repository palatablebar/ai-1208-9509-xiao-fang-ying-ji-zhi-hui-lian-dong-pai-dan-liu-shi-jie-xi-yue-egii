"""Unit tests for rogue order quarantine, truncated EOF isolation, and safe stream resync."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fire_dispatch_fsm.coordinator import FireDispatchCoordinator
from fire_dispatch_fsm.rogue_order_quarantine import (
    QuarantineCategory,
    ResyncDirective,
    find_next_frame_marker,
)
from fire_dispatch_fsm.turnout_emit_policy import EmitEventKind


class TestRogueOrderQuarantine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "quarantine.sqlite3"
        self.coord = FireDispatchCoordinator(self.db_path)

    def tearDown(self) -> None:
        self.coord.close()
        self._tmp.cleanup()

    def test_truncated_eof_dispatch_quarantined_without_commit(self) -> None:
        self.coord.open_incident_stream("INC-EOF", "s1", "east_zone", alarm_grade=3)
        raw = (
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=eof-ok]'
            '{"station":"东一站","vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=eof-cut]'
            '{"station":"东二站","vehicles":[{"category":"pumper","count":2'
        ).encode("utf-8")
        evs = self.coord.feed_bytes("INC-EOF", "s1", raw, eof=True)
        committed = [e for e in evs if e.kind == EmitEventKind.TURNOUT_COMMITTED]
        quarantined = [e for e in evs if e.kind == EmitEventKind.FRAME_QUARANTINED]
        self.assertEqual(len(committed), 1)
        self.assertEqual(committed[0].turnout_id, "eof-ok")
        self.assertEqual(len(quarantined), 1)
        self.assertEqual(quarantined[0].reason_code, "truncated_eof_frame")
        self.assertEqual(len(self.coord.get_turnout_table("INC-EOF")), 1)
        self.assertEqual(len(self.coord.get_quarantine_log("INC-EOF")), 1)

    def test_malformed_frame_quarantined_and_resyncs_next_frame(self) -> None:
        self.coord.open_incident_stream("INC-RESYNC", "s1", "east_zone", alarm_grade=3)
        raw = (
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=bad-json]'
            '{"station":"坏帧", "vehicles": [missing_brace[/DISPATCH]'
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=unclosed-tag]'
            '{"station":"未闭合"'
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=recovered-ok]'
            '{"station":"恢复正常站","vehicles":[{"category":"pumper","count":2}]}[/DISPATCH]'
        ).encode("utf-8")
        evs = self.coord.feed_bytes("INC-RESYNC", "s1", raw, eof=True)
        committed = [e for e in evs if e.kind == EmitEventKind.TURNOUT_COMMITTED]
        quarantined = [e for e in evs if e.kind == EmitEventKind.FRAME_QUARANTINED]
        self.assertEqual(len(committed), 1)
        self.assertEqual(committed[0].turnout_id, "recovered-ok")
        self.assertEqual(len(quarantined), 2)
        reasons = {q.reason_code for q in quarantined}
        self.assertIn("malformed_json_payload", reasons)
        self.assertIn("unclosed_frame_interrupted", reasons)

    def test_escalated_order_quarantined_with_deterministic_record_id(self) -> None:
        raw = (
            '[DISPATCH level=2 commander=STATION_CAPTAIN plan=v1 key=esc-1]'
            '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
        ).encode("utf-8")
        self.coord.open_incident_stream("INC-DET", "s1", "harbor_chem", alarm_grade=4)
        evs1 = self.coord.feed_bytes("INC-DET", "s1", raw, eof=True)

        with tempfile.TemporaryDirectory() as tmp2:
            c2 = FireDispatchCoordinator(Path(tmp2) / "det2.sqlite3")
            try:
                evs2 = c2.replay_bytes_with_chunks("INC-DET", "s1", "harbor_chem", 4, raw, [1])
            finally:
                c2.close()

        self.assertEqual(evs1[0].kind, EmitEventKind.FRAME_QUARANTINED)
        self.assertEqual(evs1[0].quarantine_id, evs2[0].quarantine_id)
        self.assertEqual(evs1[0].reason_code, "escalation_hazmat_denied")

    def test_circuit_open_quarantine_recommends_halt_until_reauth(self) -> None:
        self.coord.open_incident_stream("INC-HALT", "s1", "harbor_chem", alarm_grade=4)
        bad = (
            '[DISPATCH level=2 commander=SHIFT_DISPATCHER plan=v1 key=h-1]'
            '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
            '[DISPATCH level=2 commander=SHIFT_DISPATCHER plan=v1 key=h-2]'
            '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
            '[DISPATCH level=2 commander=SHIFT_DISPATCHER plan=v1 key=h-3]'
            '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
        ).encode("utf-8")
        self.coord.feed_bytes("INC-HALT", "s1", bad, eof=True)
        summary = self.coord.quarantine.summarize_session("INC-HALT", "s1")
        self.assertEqual(summary.total_quarantined, 3)
        self.assertEqual(summary.last_resync, ResyncDirective.HALT_UNTIL_REAUTH)

    def test_quarantine_summary_aggregates_by_category_and_reason(self) -> None:
        self.coord.open_incident_stream("INC-SUM", "s1", "harbor_chem", alarm_grade=4)
        raw = (
            '[DISPATCH level=2 commander=STATION_CAPTAIN plan=v1 key=s-1]'
            '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=s-2]'
            '{"vehicles": bad_json[/DISPATCH]'
        ).encode("utf-8")
        self.coord.feed_bytes("INC-SUM", "s1", raw, eof=True)
        summary = self.coord.quarantine.summarize_session("INC-SUM", "s1")
        self.assertEqual(summary.total_quarantined, 2)
        self.assertEqual(summary.by_category.get(QuarantineCategory.AUTHORITY_ESCALATION.value), 1)
        self.assertEqual(summary.by_category.get(QuarantineCategory.PROTOCOL_SYNTAX.value), 1)

    def test_find_next_frame_marker_locates_protocol_resync_boundary(self) -> None:
        corrupted = 'garbage }]] [not_a_tag] trailing [DISPATCH level=1]{"ok":1}[/DISPATCH]'
        pos = find_next_frame_marker(corrupted, 0)
        self.assertGreater(pos, 0)
        self.assertTrue(corrupted[pos:].startswith("[DISPATCH"))
        self.assertEqual(find_next_frame_marker("no protocol tags here", 0), -1)


if __name__ == "__main__":
    unittest.main()
