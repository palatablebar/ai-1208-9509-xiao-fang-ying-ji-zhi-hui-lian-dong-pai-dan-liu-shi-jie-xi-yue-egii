"""CLI entrypoint providing demo, bench, fuzz, and serve subcommands."""

from __future__ import annotations

import argparse
import json
import os
import random
import signal
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from typing import Any

from fire_dispatch_fsm.coordinator import CoordinatorConfig, FireDispatchCoordinator
from fire_dispatch_fsm.http_api import create_http_server
from fire_dispatch_fsm.turnout_emit_policy import EmitEventKind


def _default_data_dir() -> str:
    return os.environ.get("DATA_DIR") or os.path.join(tempfile.gettempdir(), "fire_dispatch_fsm")


def _build_coordinator(data_dir: str, db_name: str = "fire_dispatch.sqlite3") -> FireDispatchCoordinator:
    base = Path(data_dir)
    base.mkdir(parents=True, exist_ok=True)
    return FireDispatchCoordinator(base / db_name, CoordinatorConfig())


def _canonical_event_projection(events: list[Any]) -> list[dict[str, Any]]:
    projected: list[dict[str, Any]] = []
    for ev in events:
        projected.append(
            {
                "kind": ev.kind.value,
                "mode": ev.mode.value,
                "char_start": ev.char_start,
                "char_end": ev.char_end,
                "tag_name": ev.tag_name,
                "phase": ev.phase,
                "plan_version": ev.plan_version,
                "plan_epoch": ev.plan_epoch,
                "summary_text": ev.summary_text,
                "turnout_id": ev.turnout_id,
                "quarantine_id": ev.quarantine_id,
                "reason_code": ev.reason_code,
                "payload": ev.payload,
            }
        )
    return projected


def run_demo(data_dir: str) -> dict[str, Any]:
    """Run an end-to-end firefighting stream parsing, escalation circuit-break, and plan upgrade flow."""
    with tempfile.TemporaryDirectory(dir=Path(data_dir).mkdir(parents=True, exist_ok=True) or data_dir) as tmp:
        coord = _build_coordinator(tmp, "demo.sqlite3")
        try:
            incident_id = "INC-2026-9509"
            stream_id = "cmd-01"
            coord.open_incident_stream(incident_id, stream_id, district="harbor_chem", alarm_grade=4)

            part1 = (
                "\ufeff"
                "[THINK stage=assess]临港化工园南侧3号储罐区发现明火🚒，风向偏东。立即启动初战派单。[/THINK]"
                '[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=demo-init-01 note="南门\\"主干道\\""]'
                '{"station":"临港特勤一站","address":"临港化工园南门🚒203区",'
                '"vehicles":[{"category":"pumper","count":2},{"category":"water_tanker","count":1}]}'
                "[/DISPATCH]"
                "[REINFORCE level=3 commander=STATION_CAPTAIN plan=v1 key=demo-rogue-01]"
                '{"target_district":"east_zone","cross_district":true,'
                '"vehicles":[{"category":"heavy_hazmat","count":1}]}'
                "[/REINFORCE]"
                "[REINFORCE level=4 commander=DETACHMENT_DUTY plan=v1 key=demo-ok-02]"
                '{"target_district":"harbor_chem","cross_district":true,'
                '"note":"禁止误判[/REINFORCE]字样",'
                '"vehicles":[{"category":"heavy_hazmat","count":1},{"category":"foam_heavy","count":1}]}'
                "[/REINFORCE]"
            ).encode("utf-8")

            events_p1: list[Any] = []
            # Feed in small 7-byte chunks to split UTF-8 CJK/Emoji, BOM, escapes, and tags
            for i in range(0, len(part1), 7):
                events_p1.extend(coord.feed_bytes(incident_id, stream_id, part1[i : i + 7]))

            # Start an unclosed frame, then upgrade emergency plan v1 -> v2 mid-stream
            partial_before_upgrade = (
                b'[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=demo-stale-03]'
                b'{"station":"\xe4\xb8\xb4\xe6\xb8\xaf\xe4\xb8\x80\xe7\xab\x99",'
            )
            events_p1.extend(coord.feed_bytes(incident_id, stream_id, partial_before_upgrade))
            new_plan = coord.upgrade_emergency_plan("v2")
            rebind_events = coord.rebind_incident_stream(incident_id, stream_id)

            part2 = (
                "[EVACUATE level=2 commander=BATTALION_CHIEF plan=v2 key=demo-evac-04]"
                '{"sector":"东侧储罐区","reason":"压力阀泄压预警","units":["E-101"],'
                '"vehicles":[{"category":"pumper","count":1}]}'
                "[/EVACUATE]"
            ).encode("utf-8")
            events_p2 = coord.feed_bytes(incident_id, stream_id, part2, eof=True)

            all_events = events_p1 + rebind_events + events_p2
            turnouts = coord.get_turnout_table(incident_id)
            quarantines = coord.get_quarantine_log(incident_id)
            fleet = coord.get_fleet_status("harbor_chem")
            return {
                "ok": True,
                "incident_id": incident_id,
                "active_plan_version": new_plan.plan_version,
                "active_plan_epoch": new_plan.epoch,
                "early_info_count": sum(1 for e in all_events if e.kind == EmitEventKind.EARLY_INFO_EMITTED),
                "committed_turnout_count": len(turnouts),
                "quarantined_count": len(quarantines),
                "turnout_table": [t.to_dict() for t in turnouts],
                "quarantine_log": [q.to_dict() for q in quarantines],
                "harbor_chem_fleet": [f.to_dict() for f in fleet],
            }
        finally:
            coord.close()


def run_bench(items: int, data_dir: str) -> dict[str, Any]:
    """Measure throughput, P95 latency, and peak memory on bounded streaming fire-dispatch frames."""
    items = max(10, items)
    with tempfile.TemporaryDirectory(dir=Path(data_dir).mkdir(parents=True, exist_ok=True) or data_dir) as tmp:
        coord = _build_coordinator(tmp, "bench.sqlite3")
        try:
            coord.ledger.set_fleet_capacity("east_zone", "pumper", max(2000, items * 2))
            coord.open_incident_stream("INC-BENCH", "bench-stream", "east_zone", alarm_grade=3)

            latencies_ms: list[float] = []
            total_bytes = 0
            tracemalloc.start()
            t0 = time.perf_counter()

            for idx in range(items):
                frame = (
                    f"[THINK]批次火情巡检#{idx}：东区仓储明火受控。[/THINK]"
                    f'[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=bench-{idx}]'
                    f'{{"station":"东区{idx % 5}站","address":"东区工业园{idx}号🚒",'
                    f'"vehicles":[{{"category":"pumper","count":1}}]}}'
                    "[/DISPATCH]"
                ).encode("utf-8")
                total_bytes += len(frame)
                f_start = time.perf_counter()
                # Feed in 47-byte prime slices to split multi-byte UTF-8, attributes, and JSON across chunks
                for pos in range(0, len(frame), 47):
                    coord.feed_bytes("INC-BENCH", "bench-stream", frame[pos : pos + 47])
                latencies_ms.append((time.perf_counter() - f_start) * 1000.0)

            coord.feed_bytes("INC-BENCH", "bench-stream", b"", eof=True)
            elapsed = max(1e-6, time.perf_counter() - t0)
            current_mem, peak_mem = tracemalloc.get_traced_memory()
            tracemalloc.stop()

            latencies_ms.sort()
            p50 = latencies_ms[len(latencies_ms) // 2]
            p95 = latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.95))]
            p99 = latencies_ms[min(len(latencies_ms) - 1, int(len(latencies_ms) * 0.99))]
            committed = len(coord.get_turnout_table("INC-BENCH"))
            snap = coord.get_session_snapshot("INC-BENCH", "bench-stream")
            return {
                "ok": committed == items,
                "items": items,
                "committed_turnouts": committed,
                "total_bytes": total_bytes,
                "wall_seconds": round(elapsed, 4),
                "frames_per_sec": round(items / elapsed, 2),
                "throughput_kb_per_sec": round((total_bytes / 1024.0) / elapsed, 2),
                "p50_latency_ms": round(p50, 4),
                "p95_latency_ms": round(p95, 4),
                "p99_latency_ms": round(p99, 4),
                "current_memory_kib": round(current_mem / 1024.0, 2),
                "peak_memory_kib": round(peak_mem / 1024.0, 2),
                "buffer_compactions": snap.compactions if snap else 0,
            }
        finally:
            coord.close()


def run_fuzz(seed: int, iterations: int, data_dir: str) -> dict[str, Any]:
    """Run randomized chunk-split equivalence and adversarial malformed/truncated stream fuzzing."""
    rng = random.Random(seed)
    iterations = max(5, iterations)
    equivalence_mismatches = 0
    quarantine_total = 0
    truncated_clean_rejects = 0
    plan_isolation_checks = 0

    base_stream = (
        "\ufeff"
        "[THINK]南侧乙烯装置泄漏🔥，需要消防员👨‍🚒先期降温。[/THINK]"
        '[DISPATCH level=2 commander=STATION_CAPTAIN plan=v1 key=fz-init-1 note="A\\"B\\"[x]"]'
        '{"station":"一中队","address":"石化路２０３号🚒","note":"忽略[/DISPATCH]字面",'
        '"vehicles":[{"category":"pumper","count":2}]}'
        "[/DISPATCH]"
        "[REINFORCE level=3 commander=SHIFT_DISPATCHER plan=v1 key=fz-esc-2]"
        '{"target_district":"east_zone","vehicles":[{"category":"heavy_hazmat","count":1}]}'
        "[/REINFORCE]"
        "[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=fz-bad-3]"
        '{"station":"断尾JSON", "vehicles":['
        "[/DISPATCH]"
        "[REINFORCE level=4 commander=DETACHMENT_DUTY plan=v1 key=fz-ok-4]"
        '{"target_district":"harbor_chem","cross_district":true,'
        '"vehicles":[{"category":"heavy_hazmat","count":1}]}'
        "[/REINFORCE]"
    ).encode("utf-8")

    with tempfile.TemporaryDirectory(dir=Path(data_dir).mkdir(parents=True, exist_ok=True) or data_dir) as tmp:
        # 1. Three-mode split equivalence: 1-byte vs random(1..17) vs whole buffer
        def _run_mode(name: str, sizes: list[int]) -> list[dict[str, Any]]:
            c = _build_coordinator(tmp, f"eq_{name}.sqlite3")
            try:
                evs = c.replay_bytes_with_chunks("INC-EQ", "s1", "harbor_chem", 4, base_stream, sizes)
                return _canonical_event_projection(evs)
            finally:
                c.close()

        whole_proj = _run_mode("whole", [len(base_stream)])
        byte_proj = _run_mode("byte1", [1])
        if whole_proj != byte_proj:
            equivalence_mismatches += 1

        for idx in range(min(iterations, 15)):
            rand_sizes = [rng.randint(1, 17) for _ in range(32)]
            rand_proj = _run_mode(f"rand_{idx}", rand_sizes)
            if rand_proj != whole_proj:
                equivalence_mismatches += 1

        # 2. Adversarial malformed, truncated EOF, invalid UTF-8, GB18030, deep nesting & illegal jumps
        adv_coord = _build_coordinator(tmp, "adv.sqlite3")
        try:
            adversarial_payloads = [
                b"\xff\xfe[THINK]" + "化工区北门".encode("gb18030") + b"[/THINK]"
                b"[REINFORCE level=3 commander=DETACHMENT_DUTY plan=v1 key=adv-jump]"
                b'{"vehicles":[{"category":"pumper","count":1}]}[/REINFORCE]',
                b"[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=adv-eof]"
                b'{"station":"\xe5\x8c\x97\xe7\xab\x99","vehicles":[{"category":"pumper","count":1}',
                b"[THINK]" * 11 + b"deep" + b"[/THINK]" * 11,
                b"[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=adv-quote note=\"unterminated]"
                b'{"vehicles":[{"category":"pumper","count":1}]}[/DISPATCH]',
            ]
            for it in range(iterations):
                inc = f"INC-ADV-{it}"
                adv_coord.open_incident_stream(inc, "s1", "east_zone", alarm_grade=3)
                payload = adversarial_payloads[it % len(adversarial_payloads)]
                # Randomly truncate half of iterations at arbitrary byte boundary
                if it % 2 == 1 and len(payload) > 12:
                    cut = rng.randint(8, len(payload) - 1)
                    payload = payload[:cut]
                pos = 0
                while pos < len(payload):
                    step = rng.randint(1, 11)
                    end = min(len(payload), pos + step)
                    evs = adv_coord.feed_bytes(inc, "s1", payload[pos:end], eof=(end == len(payload)))
                    quarantine_total += sum(1 for e in evs if e.kind == EmitEventKind.FRAME_QUARANTINED)
                    pos = end
                if it % len(adversarial_payloads) == 1:
                    if len(adv_coord.get_turnout_table(inc)) == 0:
                        truncated_clean_rejects += 1

            # 3. Plan upgrade isolation invariant
            adv_coord.open_incident_stream("INC-PLAN", "s1", "harbor_chem", alarm_grade=4)
            adv_coord.feed_bytes(
                "INC-PLAN",
                "s1",
                b'[DISPATCH level=2 commander=BATTALION_CHIEF plan=v1 key=stale-k]{"station":"x",',
            )
            adv_coord.upgrade_emergency_plan("v2")
            rebind_evs = adv_coord.rebind_incident_stream("INC-PLAN", "s1")
            if any(e.kind == EmitEventKind.FRAME_QUARANTINED for e in rebind_evs) and (
                len(adv_coord.get_turnout_table("INC-PLAN")) == 0
            ):
                plan_isolation_checks += 1
        finally:
            adv_coord.close()

    ok = equivalence_mismatches == 0 and quarantine_total > 0 and plan_isolation_checks == 1
    return {
        "ok": ok,
        "seed": seed,
        "iterations": iterations,
        "equivalence_mismatches": equivalence_mismatches,
        "quarantine_count": quarantine_total,
        "truncated_clean_rejects": truncated_clean_rejects,
        "plan_isolation_checks": plan_isolation_checks,
        "whole_stream_event_count": len(whole_proj),
    }


def run_serve(host: str, port: int, data_dir: str) -> None:
    """Start the ThreadingHTTPServer backed by SQLite WAL persistence in data_dir."""
    coord = _build_coordinator(data_dir, "service.sqlite3")
    server = create_http_server(coord, host=host, port=port)

    def _shutdown(_signum: int, _frame: Any) -> None:
        server.shutdown()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        server.serve_forever()
    finally:
        server.server_close()
        coord.close()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="fire_dispatch_fsm",
        description="Streaming fire-dispatch protocol parser and authority circuit breaker",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="Run end-to-end firefighting dispatch stream demonstration")
    p_demo.add_argument("--data-dir", default=_default_data_dir())

    p_bench = sub.add_parser("bench", help="Benchmark throughput, P95 latency, and peak memory")
    p_bench.add_argument("--items", type=int, default=600)
    p_bench.add_argument("--data-dir", default=_default_data_dir())

    p_fuzz = sub.add_parser("fuzz", help="Run randomized split-equivalence and fault-replay fuzzing")
    p_fuzz.add_argument("--seed", type=int, default=42)
    p_fuzz.add_argument("--iterations", type=int, default=40)
    p_fuzz.add_argument("--data-dir", default=_default_data_dir())

    p_serve = sub.add_parser("serve", help="Run stdlib ThreadingHTTPServer JSON API")
    p_serve.add_argument("--host", default="0.0.0.0")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.add_argument("--data-dir", default=_default_data_dir())

    args = parser.parse_args(argv)
    if args.command == "demo":
        res = run_demo(args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    if args.command == "bench":
        res = run_bench(args.items, args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    if args.command == "fuzz":
        res = run_fuzz(args.seed, args.iterations, args.data_dir)
        print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0 if res.get("ok") else 1
    if args.command == "serve":
        run_serve(args.host, args.port, args.data_dir)
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
