"""Unit tests for the 4-state incident operational protocol FSM."""

from __future__ import annotations

import unittest

from fire_dispatch_fsm.bracket_cmd_scanner import BracketCommandScanner
from fire_dispatch_fsm.incident_action_fsm import (
    FrameEventKind,
    FsmFaultCode,
    FsmLimits,
    IncidentActionFsm,
    OperationalPhase,
)


class TestIncidentActionFsm(unittest.TestCase):
    def _parse(self, text: str, fsm: IncidentActionFsm | None = None, *, confirm: bool = True):
        scanner = BracketCommandScanner()
        fsm = fsm or IncidentActionFsm()
        tokens = scanner.feed_text(text, eof=True)
        events = []
        for tok in tokens:
            evs = fsm.consume_tokens([tok])
            for ev in evs:
                if confirm and ev.kind == FrameEventKind.ACTION_FRAME and ev.action is not None:
                    fsm.confirm_phase(ev.action.target_phase)
                events.append(ev)
        events.extend(fsm.finalize(len(text)))
        return fsm, events

    def test_four_state_lifecycle_assess_initial_reinforce_evacuate(self) -> None:
        stream = (
            "[THINK]侦察阶段。[/THINK]"
            '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=k1]{"vehicles":[{"category":"pumper","count":2}]}[/DISPATCH]'
            '[REINFORCE level=4 commander=DETACHMENT_DUTY plan=v1 key=k2]{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/REINFORCE]'
            '[EVACUATE level=2 commander=BATTALION_CHIEF plan=v1 key=k3]{"units":["E-1"]}[/EVACUATE]'
            "[BRIEF]撤离完成，重新研判。[/BRIEF]"
        )
        fsm, events = self._parse(stream)
        actions = [e.action for e in events if e.kind == FrameEventKind.ACTION_FRAME and e.action]
        faults = [e.fault for e in events if e.kind == FrameEventKind.FRAME_FAULT and e.fault]
        self.assertEqual(len(faults), 0)
        self.assertEqual(
            [a.target_phase for a in actions],
            [OperationalPhase.INITIAL, OperationalPhase.REINFORCE, OperationalPhase.EVACUATE],
        )
        self.assertEqual(fsm.phase, OperationalPhase.ASSESS)

    def test_illegal_transition_depth_and_repeat_loop_blocked(self) -> None:
        # 1. Illegal IDLE -> REINFORCE jump without initial dispatch
        _, ev_jump = self._parse(
            '[REINFORCE level=3 commander=DETACHMENT_DUTY]{"vehicles":[{"category":"pumper","count":1}]}[/REINFORCE]'
        )
        self.assertTrue(
            any(e.fault and e.fault.fault_code == FsmFaultCode.INVALID_PHASE_TRANSITION for e in ev_jump)
        )

        # 2. Excessive nesting depth blocked
        deep_json = '{"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":1}}}}}}}}'
        _, ev_depth = self._parse(
            f"[DISPATCH level=1 commander=STATION_CAPTAIN]{deep_json}[/DISPATCH]",
            fsm=IncidentActionFsm(FsmLimits(max_nesting_depth=5)),
        )
        self.assertTrue(
            any(e.fault and e.fault.fault_code == FsmFaultCode.NESTING_DEPTH_EXCEEDED for e in ev_depth)
        )

        # 3. Repeat-loop guard blocks stuck identical directives
        repeated = (
            '[DISPATCH level=1 commander=STATION_CAPTAIN]{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            * 4
        )
        _, ev_loop = self._parse(
            repeated,
            fsm=IncidentActionFsm(FsmLimits(max_repeat_loop=2)),
        )
        loop_faults = [e.fault for e in ev_loop if e.fault and e.fault.fault_code == FsmFaultCode.REPEAT_LOOP_GUARD]
        self.assertEqual(len(loop_faults), 2)

    def test_malformed_json_and_non_finite_constants_rejected(self) -> None:
        stream = (
            '[DISPATCH level=1]{"vehicles":[broken[/DISPATCH]'
            '[DISPATCH level=1]{"water_tons":NaN,"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
            '[DISPATCH level=1][1,2,3][/DISPATCH]'
        )
        _, events = self._parse(stream)
        bad = [e.fault for e in events if e.fault and e.fault.fault_code == FsmFaultCode.MALFORMED_JSON_PAYLOAD]
        self.assertEqual(len(bad), 3)

    def test_mismatched_closing_tag_unwinds_safely(self) -> None:
        stream = (
            '[DISPATCH level=1]{"vehicles":[{"category":"pumper","count":1}]}[/BRIEF]'
            '[DISPATCH level=1 key=valid]{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]'
        )
        _, events = self._parse(stream)
        faults = [e.fault for e in events if e.fault and e.fault.fault_code == FsmFaultCode.MISMATCHED_CLOSE_TAG]
        actions = [e.action for e in events if e.action]
        self.assertEqual(len(faults), 1)
        self.assertEqual(len(actions), 1)
        self.assertEqual(actions[0].idempotency_key, "valid")

    def test_eof_finalization_flags_unclosed_action_frame(self) -> None:
        stream = '[DISPATCH level=2 commander=BATTALION_CHIEF]{"station":"北站","vehicles":['
        _, events = self._parse(stream)
        eof_faults = [e.fault for e in events if e.fault and e.fault.fault_code == FsmFaultCode.TRUNCATED_EOF_FRAME]
        self.assertEqual(len(eof_faults), 1)
        self.assertEqual(eof_faults[0].tag_name, "DISPATCH")

    def test_abort_inflight_frames_clears_stack_on_rebind(self) -> None:
        scanner = BracketCommandScanner()
        fsm = IncidentActionFsm()
        tokens = scanner.feed_text('[DISPATCH level=2]{"station":"x",', eof=False)
        fsm.consume_tokens(tokens)
        self.assertTrue(fsm.has_inflight_action)

        aborted = fsm.abort_inflight_frames("plan upgraded", char_pos=32)
        self.assertFalse(fsm.has_inflight_action)
        self.assertEqual(len(aborted), 1)
        assert aborted[0].fault is not None
        self.assertEqual(aborted[0].fault.fault_code, FsmFaultCode.UNCLOSED_FRAME_INTERRUPTED)


if __name__ == "__main__":
    unittest.main()
