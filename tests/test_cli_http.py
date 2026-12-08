"""End-to-end tests for CLI subcommands (demo, bench, fuzz) and live ThreadingHTTPServer API."""

from __future__ import annotations

import base64
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from fire_dispatch_fsm.cli import main as cli_main
from fire_dispatch_fsm.coordinator import FireDispatchCoordinator
from fire_dispatch_fsm.http_api import create_http_server


class TestCliAndHttpApi(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _run_cli(self, argv: list[str]) -> tuple[int, dict]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli_main(argv)
        return code, json.loads(buf.getvalue())

    def test_cli_demo_returns_ok_json_and_turnouts(self) -> None:
        code, data = self._run_cli(["demo", "--data-dir", str(self.tmp_dir)])
        self.assertEqual(code, 0)
        self.assertTrue(data["ok"])
        self.assertEqual(data["active_plan_version"], "v2")
        self.assertGreaterEqual(data["early_info_count"], 1)
        self.assertEqual(data["committed_turnout_count"], 3)
        self.assertGreaterEqual(data["quarantined_count"], 2)

    def test_cli_bench_completes_fast_with_memory_metrics(self) -> None:
        code, data = self._run_cli(["bench", "--items", "120", "--data-dir", str(self.tmp_dir)])
        self.assertEqual(code, 0)
        self.assertTrue(data["ok"])
        self.assertEqual(data["committed_turnouts"], 120)
        self.assertLess(data["wall_seconds"], 5.0)
        self.assertGreater(data["frames_per_sec"], 10.0)
        self.assertGreater(data["peak_memory_kib"], 0.0)

    def test_cli_fuzz_passes_split_equivalence_and_adversarial_checks(self) -> None:
        code, data = self._run_cli(
            ["fuzz", "--seed", "7", "--iterations", "16", "--data-dir", str(self.tmp_dir)]
        )
        self.assertEqual(code, 0)
        self.assertTrue(data["ok"])
        self.assertEqual(data["equivalence_mismatches"], 0)
        self.assertGreater(data["quarantine_count"], 0)
        self.assertEqual(data["plan_isolation_checks"], 1)

    def _start_server(self) -> tuple[FireDispatchCoordinator, object, threading.Thread, str]:
        coord = FireDispatchCoordinator(self.tmp_dir / "http_live.sqlite3")
        server = create_http_server(coord, host="127.0.0.1", port=0)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return coord, server, thread, f"http://127.0.0.1:{port}"

    def _http_json(self, url: str, payload: dict | None = None) -> tuple[int, dict]:
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data is not None else "GET")
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_http_healthz_and_routes_live_server(self) -> None:
        coord, server, thread, base = self._start_server()
        try:
            status, health = self._http_json(f"{base}/healthz")
            self.assertEqual(status, 200)
            self.assertTrue(health["ok"])
            self.assertEqual(health["journal_mode"], "wal")
            self.assertEqual(health["plan_version"], "v1")

            r_status, routes_doc = self._http_json(f"{base}/routes")
            self.assertEqual(r_status, 200)
            paths = {r["path"] for r in routes_doc["routes"]}
            self.assertIn("/api/v1/sessions/feed", paths)
            self.assertIn("/api/v1/turnouts", paths)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
            coord.close()

    def test_http_session_open_feed_and_turnout_query_endpoints(self) -> None:
        coord, server, thread, base = self._start_server()
        try:
            s1, opened = self._http_json(
                f"{base}/api/v1/sessions",
                {"incident_id": "INC-HTTP-1", "stream_id": "s1", "district": "harbor_chem", "alarm_grade": 4},
            )
            self.assertEqual(s1, 201)
            self.assertEqual(opened["session"]["bound_plan_version"], "v1")

            raw = (
                "\ufeff[THINK]火势评估正常。[/THINK]"
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=http-k1]'
                '{"station":"临港站","vehicles":[{"category":"pumper","count":2}]}[/DISPATCH]'
            ).encode("utf-8")
            s2, fed = self._http_json(
                f"{base}/api/v1/sessions/feed",
                {
                    "incident_id": "INC-HTTP-1",
                    "stream_id": "s1",
                    "chunk_b64": base64.b64encode(raw).decode("ascii"),
                    "eof": True,
                },
            )
            self.assertEqual(s2, 200)
            self.assertTrue(fed["ok"])
            self.assertGreaterEqual(fed["event_count"], 2)

            s3, turnouts = self._http_json(f"{base}/api/v1/turnouts?incident_id=INC-HTTP-1")
            self.assertEqual(s3, 200)
            self.assertEqual(turnouts["count"], 1)
            self.assertEqual(turnouts["turnouts"][0]["idempotency_key"], "http-k1")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
            coord.close()

    def test_http_plan_upgrade_rebind_and_alarm_downgrade_endpoints(self) -> None:
        coord, server, thread, base = self._start_server()
        try:
            self._http_json(
                f"{base}/api/v1/sessions",
                {"incident_id": "INC-HTTP-2", "stream_id": "s1", "district": "harbor_chem", "alarm_grade": 4},
            )
            self._http_json(
                f"{base}/api/v1/sessions/feed",
                {
                    "incident_id": "INC-HTTP-2",
                    "stream_id": "s1",
                    "chunk_text": '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=h-stale]{"station":"x",',
                },
            )
            up_status, up_doc = self._http_json(
                f"{base}/api/v1/plans/upgrade",
                {"plan_version": "v2", "min_tier_for_restricted": "BRIGADE_COMMANDER"},
            )
            self.assertEqual(up_status, 200)
            self.assertEqual(up_doc["plan"]["epoch"], 2)

            rb_status, rb_doc = self._http_json(
                f"{base}/api/v1/sessions/rebind",
                {"incident_id": "INC-HTTP-2", "stream_id": "s1"},
            )
            self.assertEqual(rb_status, 200)
            kinds = {e["kind"] for e in rb_doc["events"]}
            self.assertIn("frame_quarantined", kinds)
            self.assertIn("plan_rebound", kinds)

            dg_status, dg_doc = self._http_json(
                f"{base}/api/v1/sessions/alarm-grade",
                {"incident_id": "INC-HTTP-2", "stream_id": "s1", "alarm_grade": 1},
            )
            self.assertEqual(dg_status, 200)
            self.assertEqual(dg_doc["session"]["alarm_grade"], 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
            coord.close()

    def test_http_fleet_and_quarantine_audit_endpoints(self) -> None:
        coord, server, thread, base = self._start_server()
        try:
            self._http_json(
                f"{base}/api/v1/sessions",
                {"incident_id": "INC-HTTP-3", "stream_id": "s1", "district": "harbor_chem", "alarm_grade": 4},
            )
            self._http_json(
                f"{base}/api/v1/sessions/feed",
                {
                    "incident_id": "INC-HTTP-3",
                    "stream_id": "s1",
                    "chunk_text": (
                        '[DISPATCH level=2 commander=STATION_CAPTAIN plan=v1 key=h-esc]'
                        '{"vehicles":[{"category":"heavy_hazmat","count":1}]}[/DISPATCH]'
                    ),
                    "eof": True,
                },
            )
            q_status, q_doc = self._http_json(f"{base}/api/v1/quarantines?incident_id=INC-HTTP-3")
            self.assertEqual(q_status, 200)
            self.assertEqual(q_doc["count"], 1)
            self.assertEqual(q_doc["quarantines"][0]["reason_code"], "escalation_hazmat_denied")

            f_status, f_doc = self._http_json(f"{base}/api/v1/fleet?district=harbor_chem")
            self.assertEqual(f_status, 200)
            self.assertGreaterEqual(f_doc["count"], 4)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)
            coord.close()


if __name__ == "__main__":
    unittest.main()
