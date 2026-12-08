"""Multi-session alarm stream router with amortized O(1) cursor buffers and quota isolation."""

from __future__ import annotations

import threading
from dataclasses import dataclass, field

from fire_dispatch_fsm.command_wal_ledger.contracts import IncidentSessionRecord, SessionLifecycle
from fire_dispatch_fsm.command_wal_ledger.service import CommandWalLedger

from .contracts import (
    BackpressureReason,
    IngestReceipt,
    RouterQuotaConfig,
    SessionBufferSnapshot,
    StreamBackpressureError,
)


class BoundedCursorBuffer:
    """Cursor-indexed bytearray buffer avoiding O(N^2) prefix slicing during streaming reads."""

    def __init__(self, max_bytes: int, compaction_threshold: int = 4096) -> None:
        self._buf = bytearray()
        self._read_pos = 0
        self._max_bytes = max_bytes
        self._compaction_threshold = max(64, compaction_threshold)
        self._compactions = 0

    @property
    def unread_bytes(self) -> int:
        return len(self._buf) - self._read_pos

    @property
    def compactions(self) -> int:
        return self._compactions

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    def append(self, data: bytes | bytearray | memoryview) -> int:
        incoming = len(data)
        if incoming == 0:
            return 0
        if self.unread_bytes + incoming > self._max_bytes:
            raise ValueError(f"buffer capacity exceeded: {self.unread_bytes + incoming} > {self._max_bytes}")
        if self._read_pos > 0 and self._read_pos == len(self._buf):
            self._buf.clear()
            self._read_pos = 0
        self._buf.extend(data)
        return incoming

    def drain(self, max_bytes: int | None = None) -> bytes:
        avail = self.unread_bytes
        if avail <= 0:
            return b""
        take = avail if max_bytes is None else min(avail, max(0, max_bytes))
        if take <= 0:
            return b""
        start = self._read_pos
        end = start + take
        out = bytes(memoryview(self._buf)[start:end])
        self._read_pos = end
        self._maybe_compact()
        return out

    def clear_unread(self) -> bytes:
        discarded = self.drain(None)
        self._buf.clear()
        self._read_pos = 0
        return discarded

    def _maybe_compact(self) -> None:
        if self._read_pos == len(self._buf):
            self._buf.clear()
            self._read_pos = 0
            return
        if self._read_pos >= self._compaction_threshold and (
            self._read_pos * 2 >= len(self._buf) or self._read_pos >= self._compaction_threshold * 2
        ):
            del self._buf[: self._read_pos]
            self._read_pos = 0
            self._compactions += 1


@dataclass
class _SessionSlot:
    incident_id: str
    stream_id: str
    district: str
    bound_plan_version: str
    bound_epoch: int
    alarm_grade: int
    ledger_row_version: int
    buffer: BoundedCursorBuffer
    total_ingested_bytes: int = 0
    total_drained_bytes: int = 0
    chunks_received: int = 0
    closed: bool = False
    stale_version: bool = False
    observed_policy_seq: int = -1
    sequence_counter: int = field(default=0)


class AlarmStreamRouter:
    """Isolates concurrent fireground streams with bounded memory and WAL plan binding."""

    def __init__(self, ledger: CommandWalLedger, config: RouterQuotaConfig | None = None) -> None:
        self._ledger = ledger
        self._config = config or RouterQuotaConfig()
        self._config.validate()
        self._lock = threading.RLock()
        self._sessions: dict[tuple[str, str], _SessionSlot] = {}
        self._total_buffered_bytes = 0

    @property
    def total_buffered_bytes(self) -> int:
        with self._lock:
            return self._total_buffered_bytes

    @property
    def active_session_count(self) -> int:
        with self._lock:
            return sum(1 for s in self._sessions.values() if not s.closed)

    def open_session(
        self,
        incident_id: str,
        stream_id: str,
        district: str,
        alarm_grade: int,
    ) -> SessionBufferSnapshot:
        """Bind or resume a stream session against the WAL ledger's active emergency plan."""
        key = (incident_id, stream_id)
        with self._lock:
            existing = self._sessions.get(key)
            if existing is not None and not existing.closed:
                return self._snapshot_locked(existing)
            if self.active_session_count >= self._config.max_active_sessions:
                raise StreamBackpressureError(
                    BackpressureReason.ROUTER_MEMORY_LIMIT,
                    incident_id,
                    stream_id,
                    f"Active session limit reached ({self._config.max_active_sessions})",
                    buffered_bytes=self._total_buffered_bytes,
                    limit_bytes=self._config.max_total_buffer_bytes,
                )
            record: IncidentSessionRecord = self._ledger.register_session(
                incident_id=incident_id,
                stream_id=stream_id,
                district=district,
                alarm_grade=alarm_grade,
            )
            slot = _SessionSlot(
                incident_id=record.incident_id,
                stream_id=record.stream_id,
                district=record.district,
                bound_plan_version=record.bound_plan_version,
                bound_epoch=record.bound_epoch,
                alarm_grade=record.alarm_grade,
                ledger_row_version=record.row_version,
                buffer=BoundedCursorBuffer(
                    max_bytes=self._config.max_session_buffer_bytes,
                    compaction_threshold=self._config.compaction_threshold_bytes,
                ),
                stale_version=(record.status == SessionLifecycle.STALE_REBIND_REQUIRED),
                observed_policy_seq=self._ledger.policy_mutation_seq,
            )
            self._sessions[key] = slot
            return self._snapshot_locked(slot)

    def ingest_chunk(self, incident_id: str, stream_id: str, chunk: bytes | bytearray) -> IngestReceipt:
        """Append incoming stream bytes after enforcing per-session and global buffer quotas."""
        key = (incident_id, stream_id)
        payload = bytes(chunk)
        with self._lock:
            slot = self._sessions.get(key)
            if slot is None:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_NOT_REGISTERED,
                    incident_id,
                    stream_id,
                    f"Stream session {incident_id}/{stream_id} is not registered",
                )
            if slot.closed:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_CLOSED,
                    incident_id,
                    stream_id,
                    f"Stream session {incident_id}/{stream_id} is already closed",
                )

            size = len(payload)
            if slot.buffer.unread_bytes + size > self._config.max_session_buffer_bytes:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_BUFFER_OVERFLOW,
                    incident_id,
                    stream_id,
                    f"Session {incident_id}/{stream_id} buffer quota exceeded",
                    buffered_bytes=slot.buffer.unread_bytes + size,
                    limit_bytes=self._config.max_session_buffer_bytes,
                )
            if self._total_buffered_bytes + size > self._config.max_total_buffer_bytes:
                raise StreamBackpressureError(
                    BackpressureReason.ROUTER_MEMORY_LIMIT,
                    incident_id,
                    stream_id,
                    "Global router buffer quota exceeded",
                    buffered_bytes=self._total_buffered_bytes + size,
                    limit_bytes=self._config.max_total_buffer_bytes,
                )

            slot.buffer.append(payload)
            slot.total_ingested_bytes += size
            slot.chunks_received += 1
            self._total_buffered_bytes += size

            # Refresh session staleness from WAL ledger only when plan/grade policy mutated
            cur_policy_seq = self._ledger.policy_mutation_seq
            if slot.observed_policy_seq != cur_policy_seq:
                active_plan = self._ledger.get_active_plan()
                ledger_sess = self._ledger.get_session(incident_id, stream_id)
                if ledger_sess is not None:
                    slot.ledger_row_version = ledger_sess.row_version
                    slot.alarm_grade = ledger_sess.alarm_grade
                    slot.stale_version = (
                        slot.bound_epoch != active_plan.epoch
                        or ledger_sess.status == SessionLifecycle.STALE_REBIND_REQUIRED
                    )
                slot.observed_policy_seq = cur_policy_seq

            return IngestReceipt(
                incident_id=incident_id,
                stream_id=stream_id,
                accepted_bytes=size,
                unread_bytes=slot.buffer.unread_bytes,
                total_ingested_bytes=slot.total_ingested_bytes,
                bound_plan_version=slot.bound_plan_version,
                bound_epoch=slot.bound_epoch,
                stale_version_detected=slot.stale_version,
            )

    def drain_chunk(self, incident_id: str, stream_id: str, max_bytes: int | None = None) -> bytes:
        """Drain buffered raw bytes for downstream UTF-8 stitching while updating memory accounting."""
        key = (incident_id, stream_id)
        with self._lock:
            slot = self._sessions.get(key)
            if slot is None:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_NOT_REGISTERED,
                    incident_id,
                    stream_id,
                    f"Stream session {incident_id}/{stream_id} is not registered",
                )
            data = slot.buffer.drain(max_bytes)
            drained = len(data)
            slot.total_drained_bytes += drained
            self._total_buffered_bytes = max(0, self._total_buffered_bytes - drained)
            return data

    def sync_session_plan(self, incident_id: str, stream_id: str) -> SessionBufferSnapshot:
        """Refresh a session's bound emergency plan version after stale-frame quarantine."""
        key = (incident_id, stream_id)
        with self._lock:
            slot = self._sessions.get(key)
            if slot is None:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_NOT_REGISTERED,
                    incident_id,
                    stream_id,
                    f"Stream session {incident_id}/{stream_id} is not registered",
                )
            ledger_sess = self._ledger.get_session(incident_id, stream_id)
            if ledger_sess is None:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_NOT_REGISTERED,
                    incident_id,
                    stream_id,
                    f"Session {incident_id}/{stream_id} missing from ledger",
                )
            updated = self._ledger.rebind_session_to_active_plan(
                incident_id, stream_id, expected_row_version=ledger_sess.row_version
            )
            slot.bound_plan_version = updated.bound_plan_version
            slot.bound_epoch = updated.bound_epoch
            slot.alarm_grade = updated.alarm_grade
            slot.ledger_row_version = updated.row_version
            slot.stale_version = False
            return self._snapshot_locked(slot)

    def close_session(self, incident_id: str, stream_id: str) -> SessionBufferSnapshot:
        """Mark a session closed and release any unread buffer memory back to router quotas."""
        key = (incident_id, stream_id)
        with self._lock:
            slot = self._sessions.get(key)
            if slot is None:
                raise StreamBackpressureError(
                    BackpressureReason.SESSION_NOT_REGISTERED,
                    incident_id,
                    stream_id,
                    f"Stream session {incident_id}/{stream_id} is not registered",
                )
            dropped = slot.buffer.clear_unread()
            self._total_buffered_bytes = max(0, self._total_buffered_bytes - len(dropped))
            slot.closed = True
            return self._snapshot_locked(slot)

    def get_snapshot(self, incident_id: str, stream_id: str) -> SessionBufferSnapshot | None:
        with self._lock:
            slot = self._sessions.get((incident_id, stream_id))
            return self._snapshot_locked(slot) if slot is not None else None

    def list_snapshots(self) -> list[SessionBufferSnapshot]:
        with self._lock:
            return [self._snapshot_locked(slot) for slot in self._sessions.values()]

    def _snapshot_locked(self, slot: _SessionSlot) -> SessionBufferSnapshot:
        return SessionBufferSnapshot(
            incident_id=slot.incident_id,
            stream_id=slot.stream_id,
            district=slot.district,
            bound_plan_version=slot.bound_plan_version,
            bound_epoch=slot.bound_epoch,
            alarm_grade=slot.alarm_grade,
            ledger_row_version=slot.ledger_row_version,
            unread_bytes=slot.buffer.unread_bytes,
            total_ingested_bytes=slot.total_ingested_bytes,
            total_drained_bytes=slot.total_drained_bytes,
            chunks_received=slot.chunks_received,
            compactions=slot.buffer.compactions,
            stale_version=slot.stale_version,
            closed=slot.closed,
        )
