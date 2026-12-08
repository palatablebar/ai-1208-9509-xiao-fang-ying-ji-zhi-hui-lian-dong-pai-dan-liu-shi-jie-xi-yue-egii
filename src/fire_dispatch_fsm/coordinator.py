"""End-to-end streaming fire dispatch coordinator orchestrating all eight domain subpackages."""

from __future__ import annotations

from collections import deque
import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fire_dispatch_fsm.alarm_stream_router import (
    AlarmStreamRouter,
    RouterQuotaConfig,
    SessionBufferSnapshot,
)
from fire_dispatch_fsm.authority_tier_guard import AuthorityGuardConfig, AuthorityTierGuard
from fire_dispatch_fsm.bracket_cmd_scanner import BracketCommandScanner, ScannerLimits
from fire_dispatch_fsm.command_wal_ledger import (
    CommandWalLedger,
    EmergencyPlanSpec,
    FleetSlotRecord,
    IncidentSessionRecord,
    QuarantineAuditRecord,
    TurnoutCommitRecord,
)
from fire_dispatch_fsm.incident_action_fsm import FsmLimits, IncidentActionFsm, OperationalPhase
from fire_dispatch_fsm.rogue_order_quarantine import RogueOrderQuarantine
from fire_dispatch_fsm.turnout_emit_policy import (
    ArbitrationMode,
    EmitEventKind,
    EmitPolicyConfig,
    TurnoutEmitPolicy,
    TurnoutStreamEvent,
)
from fire_dispatch_fsm.utf8_incident_stitch import Utf8IncidentStitcher


@dataclass(frozen=True)
class CoordinatorConfig:
    """Aggregated configuration for all streaming pipeline stages."""

    router_quota: RouterQuotaConfig = field(default_factory=RouterQuotaConfig)
    scanner_limits: ScannerLimits = field(default_factory=ScannerLimits)
    fsm_limits: FsmLimits = field(default_factory=FsmLimits)
    authority_guard: AuthorityGuardConfig = field(default_factory=AuthorityGuardConfig)
    emit_policy: EmitPolicyConfig = field(default_factory=EmitPolicyConfig)
    allow_gb18030_fallback: bool = True

    @classmethod
    def from_json_file(cls, path: str | Path) -> CoordinatorConfig:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        rq = raw.get("router_quota", {})
        sl = raw.get("scanner_limits", {})
        fl = raw.get("fsm_limits", {})
        ag = raw.get("authority_guard", {})
        ep = raw.get("emit_policy", {})
        return cls(
            router_quota=RouterQuotaConfig(
                max_session_buffer_bytes=int(rq.get("max_session_buffer_bytes", 65536)),
                max_total_buffer_bytes=int(rq.get("max_total_buffer_bytes", 524288)),
                compaction_threshold_bytes=int(rq.get("compaction_threshold_bytes", 4096)),
                max_active_sessions=int(rq.get("max_active_sessions", 128)),
            ),
            scanner_limits=ScannerLimits(
                max_tag_header_chars=int(sl.get("max_tag_header_chars", 1024)),
                max_payload_chars=int(sl.get("max_payload_chars", 32768)),
                text_emit_stride=int(sl.get("text_emit_stride", 64)),
                clause_delimiters=str(sl.get("clause_delimiters", "。！？；\n")),
            ),
            fsm_limits=FsmLimits(
                max_nesting_depth=int(fl.get("max_nesting_depth", 8)),
                max_repeat_loop=int(fl.get("max_repeat_loop", 3)),
                max_frame_attributes=int(fl.get("max_frame_attributes", 16)),
            ),
            authority_guard=AuthorityGuardConfig(
                circuit_trip_threshold=int(ag.get("circuit_trip_threshold", 3)),
                require_explicit_plan_match=bool(ag.get("require_explicit_plan_match", True)),
            ),
            emit_policy=EmitPolicyConfig(
                enable_early_info_emit=bool(ep.get("enable_early_info_emit", True)),
                emit_plain_prose_as_brief=bool(ep.get("emit_plain_prose_as_brief", False)),
                auto_rebind_after_isolation=bool(ep.get("auto_rebind_after_isolation", False)),
            ),
            allow_gb18030_fallback=bool(raw.get("allow_gb18030_fallback", True)),
        )


@dataclass
class _StreamPipeline:
    incident_id: str
    stream_id: str
    stitcher: Utf8IncidentStitcher
    scanner: BracketCommandScanner
    fsm: IncidentActionFsm
    char_to_byte_end: dict[int, int] = field(default_factory=dict)
    pruned_below_char: int = 0
    all_events: deque[TurnoutStreamEvent] = field(default_factory=lambda: deque(maxlen=256))

    def record_byte_ends(self, char_start: int, byte_ends: tuple[int, ...]) -> None:
        base = char_start + 1
        mapping = self.char_to_byte_end
        for idx, b_end in enumerate(byte_ends):
            mapping[base + idx] = b_end

    def byte_offset_for_char_end(self, char_end: int) -> int:
        if char_end <= 0:
            return self.stitcher.bom_stripped_bytes
        exact = self.char_to_byte_end.get(char_end)
        if exact is not None:
            return exact
        return self.stitcher.byte_cursor

    def prune_offset_map(self, keep_from_char: int) -> None:
        if keep_from_char <= self.pruned_below_char + 256:
            return
        self.char_to_byte_end = {
            k: v for k, v in self.char_to_byte_end.items() if k >= keep_from_char
        }
        self.pruned_below_char = keep_from_char


class FireDispatchCoordinator:
    """High-level coordinator uniting routing, UTF-8 stitching, scanning, FSM, guard, and WAL commit."""

    def __init__(
        self,
        db_path: str | Path,
        config: CoordinatorConfig | None = None,
    ) -> None:
        self.config = config or CoordinatorConfig()
        self.ledger = CommandWalLedger(db_path)
        self.router = AlarmStreamRouter(self.ledger, self.config.router_quota)
        self.guard = AuthorityTierGuard(self.ledger, self.config.authority_guard)
        self.quarantine = RogueOrderQuarantine(self.ledger)
        self.emit_policy = TurnoutEmitPolicy(
            self.ledger, self.guard, self.quarantine, self.config.emit_policy
        )
        self._lock = threading.RLock()
        self._pipelines: dict[tuple[str, str], _StreamPipeline] = {}

    def close(self) -> None:
        self.ledger.close()

    def open_incident_stream(
        self,
        incident_id: str,
        stream_id: str,
        district: str,
        alarm_grade: int,
    ) -> SessionBufferSnapshot:
        """Open an isolated incident stream session and initialize its incremental parser pipeline."""
        with self._lock:
            snap = self.router.open_session(incident_id, stream_id, district, alarm_grade)
            key = (incident_id, stream_id)
            if key not in self._pipelines:
                ledger_sess = self.ledger.get_session(incident_id, stream_id)
                init_phase = OperationalPhase.IDLE
                if ledger_sess is not None:
                    try:
                        init_phase = OperationalPhase(ledger_sess.fsm_phase)
                    except ValueError:
                        init_phase = OperationalPhase.IDLE
                self._pipelines[key] = _StreamPipeline(
                    incident_id=incident_id,
                    stream_id=stream_id,
                    stitcher=Utf8IncidentStitcher(
                        allow_gb18030_fallback=self.config.allow_gb18030_fallback
                    ),
                    scanner=BracketCommandScanner(self.config.scanner_limits),
                    fsm=IncidentActionFsm(self.config.fsm_limits, initial_phase=init_phase),
                )
            return snap

    def feed_bytes(
        self,
        incident_id: str,
        stream_id: str,
        chunk: bytes | bytearray,
        *,
        eof: bool = False,
    ) -> list[TurnoutStreamEvent]:
        """Ingest raw wire bytes into an isolated stream session and emit resulting dispatch events."""
        key = (incident_id, stream_id)
        with self._lock:
            pipeline = self._pipelines.get(key)
            if pipeline is None:
                raise KeyError(f"Incident stream {incident_id}/{stream_id} has not been opened")

            emitted: list[TurnoutStreamEvent] = []
            if chunk:
                receipt = self.router.ingest_chunk(incident_id, stream_id, chunk)
                if receipt.stale_version_detected and pipeline.fsm.has_inflight_action:
                    emitted.extend(
                        self._isolate_inflight_locked(
                            pipeline,
                            reason="Active emergency plan upgraded or alarm downgraded while frame open",
                        )
                    )

            drained = self.router.drain_chunk(incident_id, stream_id)
            stitched = pipeline.stitcher.feed(drained, eof=eof, collect_positions=False)
            pipeline.record_byte_ends(stitched.char_start, stitched.byte_ends)
            tokens = pipeline.scanner.feed_stitched(stitched, eof=eof)

            for tok in tokens:
                for fsm_ev in pipeline.fsm.consume_tokens([tok]):
                    char_end = self._event_char_end(fsm_ev, pipeline.stitcher.char_cursor)
                    byte_wm = pipeline.byte_offset_for_char_end(char_end)
                    res = self.emit_policy.arbitrate_events(
                        [fsm_ev],
                        incident_id=incident_id,
                        stream_id=stream_id,
                        byte_watermark=byte_wm,
                        char_watermark=char_end,
                    )
                    if res.confirmed_phase is not None:
                        pipeline.fsm.confirm_phase(OperationalPhase(res.confirmed_phase))
                    emitted.extend(res.events)

            if eof:
                for fsm_ev in pipeline.fsm.finalize(pipeline.stitcher.char_cursor):
                    char_end = self._event_char_end(fsm_ev, pipeline.stitcher.char_cursor)
                    byte_wm = pipeline.byte_offset_for_char_end(char_end)
                    res = self.emit_policy.arbitrate_events(
                        [fsm_ev],
                        incident_id=incident_id,
                        stream_id=stream_id,
                        byte_watermark=byte_wm,
                        char_watermark=char_end,
                    )
                    if res.confirmed_phase is not None:
                        pipeline.fsm.confirm_phase(OperationalPhase(res.confirmed_phase))
                    emitted.extend(res.events)

            if not pipeline.fsm.has_inflight_action:
                pipeline.prune_offset_map(max(0, pipeline.stitcher.char_cursor - 64))

            pipeline.all_events.extend(emitted)
            return emitted

    def _event_char_end(self, fsm_ev: Any, fallback: int) -> int:
        if fsm_ev.info is not None:
            return fsm_ev.info.char_end
        if fsm_ev.action is not None:
            return fsm_ev.action.char_end
        if fsm_ev.fault is not None:
            return fsm_ev.fault.char_end
        return fallback

    def _isolate_inflight_locked(
        self,
        pipeline: _StreamPipeline,
        *,
        reason: str,
    ) -> list[TurnoutStreamEvent]:
        char_pos = pipeline.stitcher.char_cursor
        byte_pos = pipeline.byte_offset_for_char_end(char_pos)
        abort_events = pipeline.fsm.abort_inflight_frames(reason, char_pos)
        if pipeline.scanner.active_action_tag:
            pipeline.scanner.abort_payload_and_resync()
        if not abort_events:
            return []
        res = self.emit_policy.arbitrate_events(
            abort_events,
            incident_id=pipeline.incident_id,
            stream_id=pipeline.stream_id,
            byte_watermark=byte_pos,
            char_watermark=char_pos,
        )
        return list(res.events)

    def upgrade_emergency_plan(
        self,
        plan_version: str,
        *,
        max_level_by_tier: dict[str, int] | None = None,
        max_units_by_tier: dict[str, int] | None = None,
        restricted_categories: tuple[str, ...] | None = None,
        min_tier_for_restricted: str | None = None,
        cross_district_min_tier: str | None = None,
    ) -> EmergencyPlanSpec:
        """Activate a new plan version, incrementing epoch and isolating stale active sessions."""
        with self._lock:
            return self.ledger.publish_plan_version(
                plan_version,
                max_level_by_tier=max_level_by_tier,
                max_units_by_tier=max_units_by_tier,
                restricted_categories=restricted_categories,
                min_tier_for_restricted=min_tier_for_restricted,
                cross_district_min_tier=cross_district_min_tier,
            )

    def downgrade_incident_alarm(
        self,
        incident_id: str,
        stream_id: str,
        new_alarm_grade: int,
    ) -> tuple[IncidentSessionRecord, list[TurnoutStreamEvent]]:
        """Update incident alarm grade and isolate any open in-flight action frames on downgrade."""
        with self._lock:
            sess = self.ledger.get_session(incident_id, stream_id)
            if sess is None:
                raise KeyError(f"Session {incident_id}/{stream_id} does not exist")
            old_grade = sess.alarm_grade
            updated = self.ledger.update_alarm_grade(
                incident_id, stream_id, new_alarm_grade, expected_row_version=sess.row_version
            )
            isolated: list[TurnoutStreamEvent] = []
            pipeline = self._pipelines.get((incident_id, stream_id))
            if new_alarm_grade < old_grade and pipeline is not None and pipeline.fsm.has_inflight_action:
                isolated = self._isolate_inflight_locked(
                    pipeline,
                    reason=f"Incident alarm downgraded {old_grade} -> {new_alarm_grade}; open frame isolated",
                )
                pipeline.all_events.extend(isolated)
            return updated, isolated

    def rebind_incident_stream(self, incident_id: str, stream_id: str) -> list[TurnoutStreamEvent]:
        """Isolate any stale uncommitted partial frame and rebind the session to the active plan."""
        with self._lock:
            pipeline = self._pipelines.get((incident_id, stream_id))
            emitted: list[TurnoutStreamEvent] = []
            if pipeline is not None and pipeline.fsm.has_inflight_action:
                emitted.extend(
                    self._isolate_inflight_locked(
                        pipeline,
                        reason="In-flight action isolated before rebinding to active plan version",
                    )
                )
            snap = self.router.sync_session_plan(incident_id, stream_id)
            char_pos = pipeline.stitcher.char_cursor if pipeline is not None else 0
            rebound = TurnoutStreamEvent(
                kind=EmitEventKind.PLAN_REBOUND,
                mode=ArbitrationMode.BUFFERED_ATOMIC_AUTH,
                incident_id=incident_id,
                stream_id=stream_id,
                char_start=char_pos,
                char_end=char_pos,
                tag_name="PLAN_SYNC",
                phase=pipeline.fsm.phase.value if pipeline is not None else OperationalPhase.IDLE.value,
                plan_version=snap.bound_plan_version,
                plan_epoch=snap.bound_epoch,
                payload={"alarm_grade": snap.alarm_grade, "row_version": snap.ledger_row_version},
            )
            emitted.append(rebound)
            if pipeline is not None:
                pipeline.all_events.extend(emitted)
            return emitted

    def reset_authority_circuit(self, incident_id: str, stream_id: str, authorizing_tier: str) -> bool:
        return self.guard.reset_circuit(incident_id, stream_id, authorizing_tier)

    def get_active_plan(self) -> EmergencyPlanSpec:
        return self.ledger.get_active_plan()

    def get_turnout_table(self, incident_id: str | None = None) -> list[TurnoutCommitRecord]:
        return self.ledger.list_turnouts(incident_id)

    def get_quarantine_log(self, incident_id: str | None = None) -> list[QuarantineAuditRecord]:
        return self.ledger.list_quarantines(incident_id)

    def get_fleet_status(self, district: str | None = None) -> list[FleetSlotRecord]:
        return self.ledger.list_fleet_slots(district)

    def get_session_snapshot(self, incident_id: str, stream_id: str) -> SessionBufferSnapshot | None:
        return self.router.get_snapshot(incident_id, stream_id)

    def replay_bytes_with_chunks(
        self,
        incident_id: str,
        stream_id: str,
        district: str,
        alarm_grade: int,
        raw_bytes: bytes,
        chunk_sizes: list[int],
    ) -> list[TurnoutStreamEvent]:
        """Feed an entire raw byte payload according to an explicit chunk-size schedule."""
        self.open_incident_stream(incident_id, stream_id, district, alarm_grade)
        emitted: list[TurnoutStreamEvent] = []
        offset = 0
        total = len(raw_bytes)
        idx = 0
        while offset < total:
            step = chunk_sizes[idx % len(chunk_sizes)] if chunk_sizes else total
            step = max(1, step)
            end = min(total, offset + step)
            is_last = end >= total
            emitted.extend(
                self.feed_bytes(incident_id, stream_id, raw_bytes[offset:end], eof=is_last)
            )
            offset = end
            idx += 1
        if total == 0:
            emitted.extend(self.feed_bytes(incident_id, stream_id, b"", eof=True))
        return emitted
