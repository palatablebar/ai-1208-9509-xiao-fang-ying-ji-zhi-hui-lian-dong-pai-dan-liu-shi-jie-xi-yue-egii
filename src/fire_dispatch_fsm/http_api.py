"""Pure standard-library ThreadingHTTPServer API exposing streaming fire dispatch operations."""

from __future__ import annotations

import base64
import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

from fire_dispatch_fsm.alarm_stream_router import StreamBackpressureError
from fire_dispatch_fsm.command_wal_ledger import LedgerError
from fire_dispatch_fsm.coordinator import FireDispatchCoordinator

API_ROUTES: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active WAL/plan status"},
    {"method": "GET", "path": "/routes", "summary": "List available HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/plans/active", "summary": "Get active emergency plan version"},
    {"method": "POST", "path": "/api/v1/plans/upgrade", "summary": "Upgrade active emergency plan version"},
    {"method": "POST", "path": "/api/v1/sessions", "summary": "Open isolated incident dispatch stream"},
    {"method": "POST", "path": "/api/v1/sessions/feed", "summary": "Feed raw/text bytes into stream parser"},
    {"method": "POST", "path": "/api/v1/sessions/rebind", "summary": "Isolate stale frames and rebind plan"},
    {"method": "POST", "path": "/api/v1/sessions/alarm-grade", "summary": "Update or downgrade incident alarm grade"},
    {"method": "POST", "path": "/api/v1/sessions/reset-circuit", "summary": "Reset open authority circuit breaker"},
    {"method": "GET", "path": "/api/v1/turnouts", "summary": "Query committed compliant turnout instruction table"},
    {"method": "GET", "path": "/api/v1/quarantines", "summary": "Query isolated rogue/malformed frame audit log"},
    {"method": "GET", "path": "/api/v1/fleet", "summary": "Query district fire fleet availability"},
]


class FireDispatchHttpServer(ThreadingHTTPServer):
    """ThreadingHTTPServer bound to a shared FireDispatchCoordinator instance."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        coordinator: FireDispatchCoordinator,
    ) -> None:
        self.coordinator = coordinator
        super().__init__(server_address, FireDispatchRequestHandler)


class FireDispatchRequestHandler(BaseHTTPRequestHandler):
    """JSON HTTP handler for fire dispatch streaming, authority guard, and WAL ledger queries."""

    server: FireDispatchHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, status: int, body: dict[str, Any]) -> None:
        encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.end_headers()
        self.wfile.write(encoded)

    def _read_json_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0")
        try:
            length = int(length_hdr)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header") from exc
        if length < 0 or length > 2_097_152:
            raise ValueError("Request payload size out of bounds")
        if length == 0:
            return {}
        raw = self.rfile.read(length)
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON request body must be an object")
        return data

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path
        params = parse_qs(parsed.query)
        coord = self.server.coordinator

        try:
            if route == "/healthz":
                plan = coord.get_active_plan()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "service": "fire_dispatch_fsm",
                        "journal_mode": coord.ledger.get_journal_mode(),
                        "plan_version": plan.plan_version,
                        "plan_epoch": plan.epoch,
                        "active_sessions": coord.router.active_session_count,
                    },
                )
                return

            if route == "/routes":
                self._send_json(HTTPStatus.OK, {"ok": True, "routes": API_ROUTES})
                return

            if route == "/api/v1/plans/active":
                plan = coord.get_active_plan()
                self._send_json(HTTPStatus.OK, {"ok": True, "plan": plan.to_dict()})
                return

            if route == "/api/v1/turnouts":
                incident_id = params.get("incident_id", [None])[0]
                records = coord.get_turnout_table(incident_id)
                self._send_json(
                    HTTPStatus.OK,
                    {"ok": True, "count": len(records), "turnouts": [r.to_dict() for r in records]},
                )
                return

            if route == "/api/v1/quarantines":
                incident_id = params.get("incident_id", [None])[0]
                records = coord.get_quarantine_log(incident_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "count": len(records),
                        "quarantines": [r.to_dict() for r in records],
                    },
                )
                return

            if route == "/api/v1/fleet":
                district = params.get("district", [None])[0]
                slots = coord.get_fleet_status(district)
                self._send_json(
                    HTTPStatus.OK,
                    {"ok": True, "count": len(slots), "fleet": [s.to_dict() for s in slots]},
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route {route}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        route = parsed.path
        coord = self.server.coordinator

        try:
            body = self._read_json_body()
        except ValueError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
            return

        try:
            if route == "/api/v1/sessions":
                incident_id = str(body.get("incident_id", "")).strip()
                stream_id = str(body.get("stream_id", "primary")).strip()
                district = str(body.get("district", "east_zone")).strip()
                alarm_grade = int(body.get("alarm_grade", 2))
                if not incident_id:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "incident_id required"})
                    return
                snap = coord.open_incident_stream(incident_id, stream_id, district, alarm_grade)
                self._send_json(HTTPStatus.CREATED, {"ok": True, "session": snap.to_dict()})
                return

            if route == "/api/v1/sessions/feed":
                incident_id = str(body.get("incident_id", "")).strip()
                stream_id = str(body.get("stream_id", "primary")).strip()
                eof = bool(body.get("eof", False))
                if "chunk_b64" in body and body["chunk_b64"] is not None:
                    raw_chunk = base64.b64decode(str(body["chunk_b64"]))
                else:
                    raw_chunk = str(body.get("chunk_text", "")).encode("utf-8")
                events = coord.feed_bytes(incident_id, stream_id, raw_chunk, eof=eof)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "event_count": len(events),
                        "events": [ev.to_dict() for ev in events],
                    },
                )
                return

            if route == "/api/v1/sessions/rebind":
                incident_id = str(body.get("incident_id", "")).strip()
                stream_id = str(body.get("stream_id", "primary")).strip()
                events = coord.rebind_incident_stream(incident_id, stream_id)
                self._send_json(
                    HTTPStatus.OK,
                    {"ok": True, "events": [ev.to_dict() for ev in events]},
                )
                return

            if route == "/api/v1/sessions/alarm-grade":
                incident_id = str(body.get("incident_id", "")).strip()
                stream_id = str(body.get("stream_id", "primary")).strip()
                alarm_grade = int(body.get("alarm_grade", 1))
                updated, isolated = coord.downgrade_incident_alarm(incident_id, stream_id, alarm_grade)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "session": updated.to_dict(),
                        "isolated_events": [ev.to_dict() for ev in isolated],
                    },
                )
                return

            if route == "/api/v1/sessions/reset-circuit":
                incident_id = str(body.get("incident_id", "")).strip()
                stream_id = str(body.get("stream_id", "primary")).strip()
                auth_tier = str(body.get("authorizing_tier", "")).strip()
                cleared = coord.reset_authority_circuit(incident_id, stream_id, auth_tier)
                snapshot = coord.guard.get_circuit_snapshot(incident_id, stream_id)
                status = HTTPStatus.OK if cleared else HTTPStatus.FORBIDDEN
                self._send_json(
                    status,
                    {
                        "ok": cleared,
                        "circuit_cleared": cleared,
                        "trip_count": snapshot["trip_count"],
                        "circuit_open": snapshot["circuit_open"],
                        "authorizing_tier": auth_tier,
                    },
                )
                return

            if route == "/api/v1/plans/upgrade":
                plan_version = str(body.get("plan_version", "")).strip()
                if not plan_version:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": "plan_version required"})
                    return
                restricted = body.get("restricted_categories")
                plan = coord.upgrade_emergency_plan(
                    plan_version,
                    max_level_by_tier=body.get("max_level_by_tier"),
                    max_units_by_tier=body.get("max_units_by_tier"),
                    restricted_categories=tuple(restricted) if restricted is not None else None,
                    min_tier_for_restricted=body.get("min_tier_for_restricted"),
                    cross_district_min_tier=body.get("cross_district_min_tier"),
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "plan": plan.to_dict()})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": f"Unknown route {route}"})
        except KeyError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": str(exc)})
        except StreamBackpressureError as exc:
            self._send_json(
                HTTPStatus.TOO_MANY_REQUESTS,
                {"ok": False, "code": exc.reason.value, "error": exc.message},
            )
        except LedgerError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {"ok": False, "code": exc.code, "error": exc.message},
            )
        except (ValueError, TypeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})


def create_http_server(
    coordinator: FireDispatchCoordinator,
    host: str = "127.0.0.1",
    port: int = 8000,
) -> FireDispatchHttpServer:
    """Instantiate a ready-to-serve ThreadingHTTPServer bound to coordinator."""
    return FireDispatchHttpServer((host, port), coordinator)
