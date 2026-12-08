"""SQLite WAL storage engine for emergency plan versions, session watermarks, and idempotent turnouts."""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .contracts import (
    CircuitStateRecord,
    EmergencyPlanSpec,
    FleetShortageError,
    FleetSlotRecord,
    IdempotencyConflictError,
    IncidentSessionRecord,
    LedgerError,
    QuarantineAuditRecord,
    SessionLifecycle,
    StaleStateVersionError,
    TurnoutCommitRecord,
    TurnoutCommitRequest,
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _canonical_digest(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class CommandWalLedger:
    """Thread-safe SQLite WAL ledger governing plans, sessions, fleet inventory, and commits."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._active_plan_cache: EmergencyPlanSpec | None = None
        self._policy_mutation_seq = 0
        self._configure_pragmas()
        self._init_schema()
        self._seed_defaults()

    @property
    def policy_mutation_seq(self) -> int:
        return self._policy_mutation_seq

    def _configure_pragmas(self) -> None:
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS emergency_plans (
                plan_version TEXT PRIMARY KEY,
                epoch INTEGER NOT NULL UNIQUE,
                max_level_json TEXT NOT NULL,
                max_units_json TEXT NOT NULL,
                restricted_json TEXT NOT NULL,
                min_tier_restricted TEXT NOT NULL,
                cross_district_min_tier TEXT NOT NULL,
                active INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS incident_sessions (
                incident_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                district TEXT NOT NULL,
                bound_plan_version TEXT NOT NULL,
                bound_epoch INTEGER NOT NULL,
                alarm_grade INTEGER NOT NULL,
                byte_watermark INTEGER NOT NULL,
                char_watermark INTEGER NOT NULL,
                fsm_phase TEXT NOT NULL,
                status TEXT NOT NULL,
                row_version INTEGER NOT NULL,
                updated_at TEXT NOT NULL,
                PRIMARY KEY (incident_id, stream_id)
            );

            CREATE TABLE IF NOT EXISTS fleet_allocations (
                district TEXT NOT NULL,
                category TEXT NOT NULL,
                total_units INTEGER NOT NULL,
                occupied_units INTEGER NOT NULL,
                row_version INTEGER NOT NULL,
                PRIMARY KEY (district, category)
            );

            CREATE TABLE IF NOT EXISTS committed_turnouts (
                idempotency_key TEXT PRIMARY KEY,
                incident_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                district TEXT NOT NULL,
                plan_version TEXT NOT NULL,
                plan_epoch INTEGER NOT NULL,
                action_kind TEXT NOT NULL,
                alarm_level INTEGER NOT NULL,
                commander_tier TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                payload_sha256 TEXT NOT NULL,
                char_start INTEGER NOT NULL,
                char_end INTEGER NOT NULL,
                committed_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS quarantine_records (
                record_id TEXT PRIMARY KEY,
                incident_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                reason_code TEXT NOT NULL,
                detail TEXT NOT NULL,
                plan_version TEXT NOT NULL,
                plan_epoch INTEGER NOT NULL,
                byte_offset INTEGER NOT NULL,
                char_start INTEGER NOT NULL,
                char_end INTEGER NOT NULL,
                raw_excerpt TEXT NOT NULL,
                metadata_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS authority_circuit_state (
                incident_id TEXT NOT NULL,
                stream_id TEXT NOT NULL,
                trip_count INTEGER NOT NULL DEFAULT 0,
                circuit_open INTEGER NOT NULL DEFAULT 0,
                reset_by TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (incident_id, stream_id)
            );
            """
        )

    def _seed_defaults(self) -> None:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS cnt FROM emergency_plans").fetchone()
            if row["cnt"] == 0:
                now = _utc_now()
                self._conn.execute("BEGIN IMMEDIATE")
                try:
                    self._conn.execute(
                        """
                        INSERT INTO emergency_plans (
                            plan_version, epoch, max_level_json, max_units_json,
                            restricted_json, min_tier_restricted, cross_district_min_tier,
                            active, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                        """,
                        (
                            "v1",
                            1,
                            json.dumps(
                                {
                                    "SHIFT_DISPATCHER": 1,
                                    "STATION_CAPTAIN": 2,
                                    "BATTALION_CHIEF": 3,
                                    "DETACHMENT_DUTY": 4,
                                    "BRIGADE_COMMANDER": 5,
                                }
                            ),
                            json.dumps(
                                {
                                    "SHIFT_DISPATCHER": 2,
                                    "STATION_CAPTAIN": 4,
                                    "BATTALION_CHIEF": 6,
                                    "DETACHMENT_DUTY": 10,
                                    "BRIGADE_COMMANDER": 16,
                                }
                            ),
                            json.dumps(["heavy_hazmat", "foam_heavy", "high_rise_platform"]),
                            "DETACHMENT_DUTY",
                            "BATTALION_CHIEF",
                            now,
                        ),
                    )
                    default_fleet = [
                        ("east_zone", "pumper", 8),
                        ("east_zone", "water_tanker", 6),
                        ("east_zone", "rescue", 4),
                        ("east_zone", "aerial_ladder", 2),
                        ("east_zone", "heavy_hazmat", 2),
                        ("east_zone", "foam_heavy", 2),
                        ("harbor_chem", "pumper", 6),
                        ("harbor_chem", "water_tanker", 6),
                        ("harbor_chem", "rescue", 4),
                        ("harbor_chem", "aerial_ladder", 3),
                        ("harbor_chem", "heavy_hazmat", 3),
                        ("harbor_chem", "foam_heavy", 3),
                        ("west_oldtown", "pumper", 6),
                        ("west_oldtown", "water_tanker", 4),
                        ("west_oldtown", "rescue", 3),
                        ("west_oldtown", "aerial_ladder", 2),
                        ("west_oldtown", "heavy_hazmat", 1),
                    ]
                    self._conn.executemany(
                        """
                        INSERT OR IGNORE INTO fleet_allocations (
                            district, category, total_units, occupied_units, row_version
                        ) VALUES (?, ?, ?, 0, 1)
                        """,
                        default_fleet,
                    )
                    self._conn.execute("COMMIT")
                except Exception:
                    self._conn.execute("ROLLBACK")
                    raise

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def get_journal_mode(self) -> str:
        with self._lock:
            row = self._conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]).lower() if row else ""

    def _row_to_plan(self, row: sqlite3.Row) -> EmergencyPlanSpec:
        return EmergencyPlanSpec(
            plan_version=row["plan_version"],
            epoch=int(row["epoch"]),
            max_level_by_tier=json.loads(row["max_level_json"]),
            max_units_by_tier=json.loads(row["max_units_json"]),
            restricted_categories=tuple(json.loads(row["restricted_json"])),
            min_tier_for_restricted=row["min_tier_restricted"],
            cross_district_min_tier=row["cross_district_min_tier"],
            active=bool(row["active"]),
            created_at=row["created_at"],
        )

    def _row_to_session(self, row: sqlite3.Row) -> IncidentSessionRecord:
        return IncidentSessionRecord(
            incident_id=row["incident_id"],
            stream_id=row["stream_id"],
            district=row["district"],
            bound_plan_version=row["bound_plan_version"],
            bound_epoch=int(row["bound_epoch"]),
            alarm_grade=int(row["alarm_grade"]),
            byte_watermark=int(row["byte_watermark"]),
            char_watermark=int(row["char_watermark"]),
            fsm_phase=row["fsm_phase"],
            status=SessionLifecycle(row["status"]),
            row_version=int(row["row_version"]),
            updated_at=row["updated_at"],
        )

    def _row_to_circuit_state(self, row: sqlite3.Row) -> CircuitStateRecord:
        return CircuitStateRecord(
            incident_id=row["incident_id"],
            stream_id=row["stream_id"],
            trip_count=int(row["trip_count"]),
            circuit_open=bool(int(row["circuit_open"])),
            reset_by=row["reset_by"] or "",
            updated_at=row["updated_at"],
        )

    def get_active_plan(self) -> EmergencyPlanSpec:
        with self._lock:
            if self._active_plan_cache is not None:
                return self._active_plan_cache
            row = self._conn.execute(
                "SELECT * FROM emergency_plans WHERE active = 1 ORDER BY epoch DESC LIMIT 1"
            ).fetchone()
            if row is None:
                raise LedgerError("NO_ACTIVE_PLAN", "No active emergency plan configured")
            self._active_plan_cache = self._row_to_plan(row)
            return self._active_plan_cache

    def publish_plan_version(
        self,
        plan_version: str,
        *,
        max_level_by_tier: dict[str, int] | None = None,
        max_units_by_tier: dict[str, int] | None = None,
        restricted_categories: tuple[str, ...] | None = None,
        min_tier_for_restricted: str | None = None,
        cross_district_min_tier: str | None = None,
    ) -> EmergencyPlanSpec:
        """Atomically activate a new plan version, increment epoch, and flag older sessions stale."""
        with self._lock:
            current = self.get_active_plan()
            max_epoch_row = self._conn.execute("SELECT MAX(epoch) AS mx FROM emergency_plans").fetchone()
            next_epoch = int(max_epoch_row["mx"] or 0) + 1
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute("UPDATE emergency_plans SET active = 0")
                existing = self._conn.execute(
                    "SELECT * FROM emergency_plans WHERE plan_version = ?", (plan_version,)
                ).fetchone()
                levels = max_level_by_tier or current.max_level_by_tier
                units = max_units_by_tier or current.max_units_by_tier
                restricted = list(restricted_categories or current.restricted_categories)
                min_restricted = min_tier_for_restricted or current.min_tier_for_restricted
                cross_min = cross_district_min_tier or current.cross_district_min_tier
                if existing is not None:
                    self._conn.execute(
                        """
                        UPDATE emergency_plans
                        SET epoch = ?, max_level_json = ?, max_units_json = ?,
                            restricted_json = ?, min_tier_restricted = ?,
                            cross_district_min_tier = ?, active = 1, created_at = ?
                        WHERE plan_version = ?
                        """,
                        (
                            next_epoch,
                            json.dumps(levels),
                            json.dumps(units),
                            json.dumps(restricted),
                            min_restricted,
                            cross_min,
                            now,
                            plan_version,
                        ),
                    )
                else:
                    self._conn.execute(
                        """
                        INSERT INTO emergency_plans (
                            plan_version, epoch, max_level_json, max_units_json,
                            restricted_json, min_tier_restricted, cross_district_min_tier,
                            active, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?)
                        """,
                        (
                            plan_version,
                            next_epoch,
                            json.dumps(levels),
                            json.dumps(units),
                            json.dumps(restricted),
                            min_restricted,
                            cross_min,
                            now,
                        ),
                    )
                self._conn.execute(
                    """
                    UPDATE incident_sessions
                    SET status = ?, row_version = row_version + 1, updated_at = ?
                    WHERE status = ? AND bound_epoch < ?
                    """,
                    (SessionLifecycle.STALE_REBIND_REQUIRED.value, now, SessionLifecycle.ACTIVE.value, next_epoch),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            self._active_plan_cache = None
            self._policy_mutation_seq += 1
            return self.get_active_plan()

    def register_session(
        self,
        incident_id: str,
        stream_id: str,
        district: str,
        alarm_grade: int,
    ) -> IncidentSessionRecord:
        """Create or return an incident stream session bound to the current active plan epoch."""
        with self._lock:
            existing = self.get_session(incident_id, stream_id)
            if existing is not None:
                return existing
            plan = self.get_active_plan()
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO incident_sessions (
                        incident_id, stream_id, district, bound_plan_version, bound_epoch,
                        alarm_grade, byte_watermark, char_watermark, fsm_phase, status,
                        row_version, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 0, 0, 'IDLE', ?, 1, ?)
                    """,
                    (
                        incident_id,
                        stream_id,
                        district,
                        plan.plan_version,
                        plan.epoch,
                        alarm_grade,
                        SessionLifecycle.ACTIVE.value,
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            created = self.get_session(incident_id, stream_id)
            assert created is not None
            return created

    def get_session(self, incident_id: str, stream_id: str) -> IncidentSessionRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM incident_sessions WHERE incident_id = ? AND stream_id = ?",
                (incident_id, stream_id),
            ).fetchone()
            return self._row_to_session(row) if row is not None else None

    def list_circuit_states(self) -> list[CircuitStateRecord]:
        """Load every persisted session circuit counter/latch (used to restore after restart)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM authority_circuit_state ORDER BY updated_at ASC"
            ).fetchall()
            return [self._row_to_circuit_state(row) for row in rows]

    def get_circuit_state(self, incident_id: str, stream_id: str) -> CircuitStateRecord | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM authority_circuit_state WHERE incident_id = ? AND stream_id = ?",
                (incident_id, stream_id),
            ).fetchone()
            return self._row_to_circuit_state(row) if row is not None else None

    def upsert_circuit_state(
        self,
        incident_id: str,
        stream_id: str,
        trip_count: int,
        circuit_open: bool,
        *,
        reset_by: str = "",
    ) -> CircuitStateRecord:
        """Persist the cumulative trip count and latch; mirror the open latch onto the session."""
        now = _utc_now()
        open_flag = 1 if circuit_open else 0
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO authority_circuit_state (
                        incident_id, stream_id, trip_count, circuit_open, reset_by, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(incident_id, stream_id) DO UPDATE SET
                        trip_count = excluded.trip_count,
                        circuit_open = excluded.circuit_open,
                        reset_by = CASE WHEN excluded.reset_by <> ''
                                        THEN excluded.reset_by
                                        ELSE authority_circuit_state.reset_by END,
                        updated_at = excluded.updated_at
                    """,
                    (incident_id, stream_id, int(trip_count), open_flag, reset_by, now),
                )
                if circuit_open:
                    self._conn.execute(
                        """
                        UPDATE incident_sessions
                        SET status = ?, row_version = row_version + 1, updated_at = ?
                        WHERE incident_id = ? AND stream_id = ? AND status <> ?
                        """,
                        (
                            SessionLifecycle.CIRCUIT_OPEN.value,
                            now,
                            incident_id,
                            stream_id,
                            SessionLifecycle.CIRCUIT_OPEN.value,
                        ),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        state = self.get_circuit_state(incident_id, stream_id)
        assert state is not None
        return state

    def reset_circuit_state(
        self,
        incident_id: str,
        stream_id: str,
        authorizing_tier: str,
    ) -> CircuitStateRecord:
        """Durably clear the trip counter and open latch after detachment-level confirmation."""
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT INTO authority_circuit_state (
                        incident_id, stream_id, trip_count, circuit_open, reset_by, updated_at
                    ) VALUES (?, ?, 0, 0, ?, ?)
                    ON CONFLICT(incident_id, stream_id) DO UPDATE SET
                        trip_count = 0,
                        circuit_open = 0,
                        reset_by = excluded.reset_by,
                        updated_at = excluded.updated_at
                    """,
                    (incident_id, stream_id, authorizing_tier, now),
                )
                self._conn.execute(
                    """
                    UPDATE incident_sessions
                    SET status = ?, row_version = row_version + 1, updated_at = ?
                    WHERE incident_id = ? AND stream_id = ? AND status = ?
                    """,
                    (
                        SessionLifecycle.ACTIVE.value,
                        now,
                        incident_id,
                        stream_id,
                        SessionLifecycle.CIRCUIT_OPEN.value,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        state = self.get_circuit_state(incident_id, stream_id)
        assert state is not None
        return state

    def rebind_session_to_active_plan(
        self,
        incident_id: str,
        stream_id: str,
        expected_row_version: int,
    ) -> IncidentSessionRecord:
        """Explicitly re-bind a stale session onto the active plan version after isolating partial frames."""
        with self._lock:
            plan = self.get_active_plan()
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur = self._conn.execute(
                    """
                    UPDATE incident_sessions
                    SET bound_plan_version = ?, bound_epoch = ?,
                        status = ?, row_version = row_version + 1, updated_at = ?
                    WHERE incident_id = ? AND stream_id = ? AND row_version = ?
                    """,
                    (
                        plan.plan_version,
                        plan.epoch,
                        SessionLifecycle.ACTIVE.value,
                        now,
                        incident_id,
                        stream_id,
                        expected_row_version,
                    ),
                )
                if cur.rowcount == 0:
                    actual = self._fetch_session_version_locked(incident_id, stream_id)
                    raise StaleStateVersionError(
                        f"Session {incident_id}/{stream_id} version conflict during rebind",
                        expected_version=expected_row_version,
                        actual_version=actual,
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            updated = self.get_session(incident_id, stream_id)
            assert updated is not None
            return updated

    def update_alarm_grade(
        self,
        incident_id: str,
        stream_id: str,
        new_alarm_grade: int,
        expected_row_version: int,
    ) -> IncidentSessionRecord:
        """Update incident alarm grade with optimistic locking; downgrade marks session for isolation."""
        with self._lock:
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT alarm_grade, row_version, status FROM incident_sessions WHERE incident_id = ? AND stream_id = ?",
                    (incident_id, stream_id),
                ).fetchone()
                if row is None:
                    raise LedgerError("SESSION_NOT_FOUND", f"Session {incident_id}/{stream_id} does not exist")
                actual_version = int(row["row_version"])
                if actual_version != expected_row_version:
                    raise StaleStateVersionError(
                        f"Stale alarm grade update for {incident_id}/{stream_id}",
                        expected_version=expected_row_version,
                        actual_version=actual_version,
                    )
                next_status = (
                    SessionLifecycle.STALE_REBIND_REQUIRED.value
                    if new_alarm_grade < int(row["alarm_grade"])
                    else row["status"]
                )
                self._conn.execute(
                    """
                    UPDATE incident_sessions
                    SET alarm_grade = ?, status = ?, row_version = row_version + 1, updated_at = ?
                    WHERE incident_id = ? AND stream_id = ? AND row_version = ?
                    """,
                    (new_alarm_grade, next_status, now, incident_id, stream_id, expected_row_version),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            self._policy_mutation_seq += 1
            updated = self.get_session(incident_id, stream_id)
            assert updated is not None
            return updated

    def advance_session_watermark(
        self,
        incident_id: str,
        stream_id: str,
        *,
        expected_row_version: int,
        byte_watermark: int,
        char_watermark: int,
        fsm_phase: str,
        status: SessionLifecycle | None = None,
    ) -> IncidentSessionRecord:
        """Advance persistent stream offsets using strict optimistic version checking."""
        with self._lock:
            now = _utc_now()
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                cur_row = self._conn.execute(
                    "SELECT status, row_version FROM incident_sessions WHERE incident_id = ? AND stream_id = ?",
                    (incident_id, stream_id),
                ).fetchone()
                if cur_row is None:
                    raise LedgerError("SESSION_NOT_FOUND", f"Session {incident_id}/{stream_id} not found")
                actual_version = int(cur_row["row_version"])
                if actual_version != expected_row_version:
                    raise StaleStateVersionError(
                        f"Stale watermark update for {incident_id}/{stream_id}",
                        expected_version=expected_row_version,
                        actual_version=actual_version,
                    )
                next_status = status.value if status is not None else cur_row["status"]
                self._conn.execute(
                    """
                    UPDATE incident_sessions
                    SET byte_watermark = ?, char_watermark = ?, fsm_phase = ?,
                        status = ?, row_version = row_version + 1, updated_at = ?
                    WHERE incident_id = ? AND stream_id = ? AND row_version = ?
                    """,
                    (
                        byte_watermark,
                        char_watermark,
                        fsm_phase,
                        next_status,
                        now,
                        incident_id,
                        stream_id,
                        expected_row_version,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            updated = self.get_session(incident_id, stream_id)
            assert updated is not None
            return updated

    def _fetch_session_version_locked(self, incident_id: str, stream_id: str) -> int:
        row = self._conn.execute(
            "SELECT row_version FROM incident_sessions WHERE incident_id = ? AND stream_id = ?",
            (incident_id, stream_id),
        ).fetchone()
        return int(row["row_version"]) if row is not None else -1

    def list_fleet_slots(self, district: str | None = None) -> list[FleetSlotRecord]:
        with self._lock:
            if district:
                rows = self._conn.execute(
                    "SELECT * FROM fleet_allocations WHERE district = ? ORDER BY category", (district,)
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM fleet_allocations ORDER BY district, category"
                ).fetchall()
            return [
                FleetSlotRecord(
                    district=r["district"],
                    category=r["category"],
                    total_units=int(r["total_units"]),
                    occupied_units=int(r["occupied_units"]),
                    row_version=int(r["row_version"]),
                )
                for r in rows
            ]

    def set_fleet_capacity(self, district: str, category: str, total_units: int) -> FleetSlotRecord:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT occupied_units FROM fleet_allocations WHERE district = ? AND category = ?",
                    (district, category),
                ).fetchone()
                if row is None:
                    self._conn.execute(
                        """
                        INSERT INTO fleet_allocations (district, category, total_units, occupied_units, row_version)
                        VALUES (?, ?, ?, 0, 1)
                        """,
                        (district, category, total_units),
                    )
                else:
                    occupied = min(int(row["occupied_units"]), total_units)
                    self._conn.execute(
                        """
                        UPDATE fleet_allocations
                        SET total_units = ?, occupied_units = ?, row_version = row_version + 1
                        WHERE district = ? AND category = ?
                        """,
                        (total_units, occupied, district, category),
                    )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
            slots = [s for s in self.list_fleet_slots(district) if s.category == category]
            return slots[0]

    def commit_turnout_atomic(self, request: TurnoutCommitRequest) -> TurnoutCommitRecord:
        """Idempotently commit a validated turnout order and reserve/release fleet units atomically."""
        digest = _canonical_digest(request.payload)
        now = _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self._conn.execute(
                    "SELECT * FROM committed_turnouts WHERE idempotency_key = ?",
                    (request.idempotency_key,),
                ).fetchone()
                if existing is not None:
                    if existing["payload_sha256"] != digest:
                        raise IdempotencyConflictError(
                            request.idempotency_key,
                            existing["payload_sha256"],
                            digest,
                        )
                    sess_row = self._conn.execute(
                        "SELECT row_version FROM incident_sessions WHERE incident_id = ? AND stream_id = ?",
                        (request.incident_id, request.stream_id),
                    ).fetchone()
                    self._conn.execute("COMMIT")
                    return TurnoutCommitRecord(
                        idempotency_key=existing["idempotency_key"],
                        incident_id=existing["incident_id"],
                        stream_id=existing["stream_id"],
                        district=existing["district"],
                        plan_version=existing["plan_version"],
                        plan_epoch=int(existing["plan_epoch"]),
                        action_kind=existing["action_kind"],
                        alarm_level=int(existing["alarm_level"]),
                        commander_tier=existing["commander_tier"],
                        payload=json.loads(existing["payload_json"]),
                        payload_sha256=existing["payload_sha256"],
                        char_start=int(existing["char_start"]),
                        char_end=int(existing["char_end"]),
                        committed_at=existing["committed_at"],
                        deduplicated=True,
                        new_row_version=int(sess_row["row_version"]) if sess_row else request.expected_row_version,
                    )

                plan_row = self._conn.execute(
                    "SELECT plan_version, epoch FROM emergency_plans WHERE active = 1 ORDER BY epoch DESC LIMIT 1"
                ).fetchone()
                if plan_row is None or int(plan_row["epoch"]) != request.plan_epoch:
                    actual_epoch = int(plan_row["epoch"]) if plan_row else -1
                    raise StaleStateVersionError(
                        f"Plan epoch {request.plan_epoch} superseded by active epoch {actual_epoch}",
                        expected_version=request.plan_epoch,
                        actual_version=actual_epoch,
                    )

                sess_row = self._conn.execute(
                    "SELECT * FROM incident_sessions WHERE incident_id = ? AND stream_id = ?",
                    (request.incident_id, request.stream_id),
                ).fetchone()
                if sess_row is None:
                    raise LedgerError("SESSION_NOT_FOUND", f"Session {request.incident_id}/{request.stream_id} missing")
                if int(sess_row["row_version"]) != request.expected_row_version:
                    raise StaleStateVersionError(
                        f"Session {request.incident_id}/{request.stream_id} stale row_version",
                        expected_version=request.expected_row_version,
                        actual_version=int(sess_row["row_version"]),
                    )
                if sess_row["status"] == SessionLifecycle.STALE_REBIND_REQUIRED.value:
                    raise StaleStateVersionError(
                        f"Session {request.incident_id}/{request.stream_id} requires plan rebind before commit",
                        expected_version=int(sess_row["bound_epoch"]),
                        actual_version=int(plan_row["epoch"]),
                    )

                for category, count in request.vehicle_requests:
                    if count <= 0:
                        continue
                    slot = self._conn.execute(
                        "SELECT total_units, occupied_units, row_version FROM fleet_allocations WHERE district = ? AND category = ?",
                        (request.district, category),
                    ).fetchone()
                    if slot is None:
                        raise FleetShortageError(request.district, category, count, 0)
                    total_u = int(slot["total_units"])
                    occ_u = int(slot["occupied_units"])
                    if request.release_units:
                        new_occ = max(0, occ_u - count)
                    else:
                        avail = total_u - occ_u
                        if count > avail:
                            raise FleetShortageError(request.district, category, count, avail)
                        new_occ = occ_u + count
                    self._conn.execute(
                        """
                        UPDATE fleet_allocations
                        SET occupied_units = ?, row_version = row_version + 1
                        WHERE district = ? AND category = ? AND row_version = ?
                        """,
                        (new_occ, request.district, category, int(slot["row_version"])),
                    )

                self._conn.execute(
                    """
                    INSERT INTO committed_turnouts (
                        idempotency_key, incident_id, stream_id, district, plan_version,
                        plan_epoch, action_kind, alarm_level, commander_tier, payload_json,
                        payload_sha256, char_start, char_end, committed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        request.idempotency_key,
                        request.incident_id,
                        request.stream_id,
                        request.district,
                        request.plan_version,
                        request.plan_epoch,
                        request.action_kind,
                        request.alarm_level,
                        request.commander_tier,
                        json.dumps(request.payload, ensure_ascii=False, sort_keys=True),
                        digest,
                        request.char_start,
                        request.char_end,
                        now,
                    ),
                )
                self._conn.execute(
                    """
                    UPDATE incident_sessions
                    SET byte_watermark = ?, char_watermark = ?, fsm_phase = ?,
                        row_version = row_version + 1, updated_at = ?
                    WHERE incident_id = ? AND stream_id = ? AND row_version = ?
                    """,
                    (
                        request.next_byte_watermark,
                        request.next_char_watermark,
                        request.next_fsm_phase,
                        now,
                        request.incident_id,
                        request.stream_id,
                        request.expected_row_version,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

        return TurnoutCommitRecord(
            idempotency_key=request.idempotency_key,
            incident_id=request.incident_id,
            stream_id=request.stream_id,
            district=request.district,
            plan_version=request.plan_version,
            plan_epoch=request.plan_epoch,
            action_kind=request.action_kind,
            alarm_level=request.alarm_level,
            commander_tier=request.commander_tier,
            payload=request.payload,
            payload_sha256=digest,
            char_start=request.char_start,
            char_end=request.char_end,
            committed_at=now,
            deduplicated=False,
            new_row_version=request.expected_row_version + 1,
        )

    def record_quarantine(self, entry: QuarantineAuditRecord) -> QuarantineAuditRecord:
        now = entry.created_at or _utc_now()
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO quarantine_records (
                        record_id, incident_id, stream_id, reason_code, detail,
                        plan_version, plan_epoch, byte_offset, char_start, char_end,
                        raw_excerpt, metadata_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        entry.record_id,
                        entry.incident_id,
                        entry.stream_id,
                        entry.reason_code,
                        entry.detail,
                        entry.plan_version,
                        entry.plan_epoch,
                        entry.byte_offset,
                        entry.char_start,
                        entry.char_end,
                        entry.raw_excerpt[:512],
                        json.dumps(entry.metadata, ensure_ascii=False, sort_keys=True),
                        now,
                    ),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise
        return QuarantineAuditRecord(
            record_id=entry.record_id,
            incident_id=entry.incident_id,
            stream_id=entry.stream_id,
            reason_code=entry.reason_code,
            detail=entry.detail,
            plan_version=entry.plan_version,
            plan_epoch=entry.plan_epoch,
            byte_offset=entry.byte_offset,
            char_start=entry.char_start,
            char_end=entry.char_end,
            raw_excerpt=entry.raw_excerpt[:512],
            created_at=now,
            metadata=dict(entry.metadata),
        )

    def list_turnouts(self, incident_id: str | None = None) -> list[TurnoutCommitRecord]:
        with self._lock:
            if incident_id:
                rows = self._conn.execute(
                    "SELECT * FROM committed_turnouts WHERE incident_id = ? ORDER BY rowid ASC",
                    (incident_id,),
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM committed_turnouts ORDER BY rowid ASC").fetchall()
            return [
                TurnoutCommitRecord(
                    idempotency_key=r["idempotency_key"],
                    incident_id=r["incident_id"],
                    stream_id=r["stream_id"],
                    district=r["district"],
                    plan_version=r["plan_version"],
                    plan_epoch=int(r["plan_epoch"]),
                    action_kind=r["action_kind"],
                    alarm_level=int(r["alarm_level"]),
                    commander_tier=r["commander_tier"],
                    payload=json.loads(r["payload_json"]),
                    payload_sha256=r["payload_sha256"],
                    char_start=int(r["char_start"]),
                    char_end=int(r["char_end"]),
                    committed_at=r["committed_at"],
                )
                for r in rows
            ]

    def list_quarantines(self, incident_id: str | None = None) -> list[QuarantineAuditRecord]:
        with self._lock:
            if incident_id:
                rows = self._conn.execute(
                    "SELECT * FROM quarantine_records WHERE incident_id = ? ORDER BY rowid ASC",
                    (incident_id,),
                ).fetchall()
            else:
                rows = self._conn.execute("SELECT * FROM quarantine_records ORDER BY rowid ASC").fetchall()
            return [
                QuarantineAuditRecord(
                    record_id=r["record_id"],
                    incident_id=r["incident_id"],
                    stream_id=r["stream_id"],
                    reason_code=r["reason_code"],
                    detail=r["detail"],
                    plan_version=r["plan_version"],
                    plan_epoch=int(r["plan_epoch"]),
                    byte_offset=int(r["byte_offset"]),
                    char_start=int(r["char_start"]),
                    char_end=int(r["char_end"]),
                    raw_excerpt=r["raw_excerpt"],
                    created_at=r["created_at"],
                    metadata=json.loads(r["metadata_json"]),
                )
                for r in rows
            ]
