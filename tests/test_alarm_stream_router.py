"""Unit tests for alarm stream routing, multi-session isolation, and bounded buffer quotas."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from fire_dispatch_fsm.alarm_stream_router import (
    AlarmStreamRouter,
    BackpressureReason,
    BoundedCursorBuffer,
    RouterQuotaConfig,
    StreamBackpressureError,
)
from fire_dispatch_fsm.command_wal_ledger import CommandWalLedger


class TestAlarmStreamRouter(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.ledger = CommandWalLedger(Path(self._tmp.name) / "router.sqlite3")

    def tearDown(self) -> None:
        self.ledger.close()
        self._tmp.cleanup()

    def test_cursor_buffer_compaction_and_linear_drain(self) -> None:
        buf = BoundedCursorBuffer(max_bytes=1024, compaction_threshold=128)
        collected = bytearray()
        for i in range(40):
            chunk = f"frame-{i:02d}-payload;".encode("utf-8")
            buf.append(chunk)
            collected.extend(buf.drain(8))
        collected.extend(buf.drain())
        self.assertEqual(buf.unread_bytes, 0)
        self.assertGreaterEqual(buf.compactions, 1)
        self.assertEqual(len(collected), 40 * len("frame-00-payload;"))

    def test_multi_session_isolation_independent_buffers(self) -> None:
        router = AlarmStreamRouter(self.ledger, RouterQuotaConfig(max_session_buffer_bytes=512, max_total_buffer_bytes=2048))
        router.open_session("INC-A", "s1", "east_zone", alarm_grade=2)
        router.open_session("INC-B", "s1", "harbor_chem", alarm_grade=4)

        router.ingest_chunk("INC-A", "s1", b"[THINK]east-alpha[/THINK]")
        router.ingest_chunk("INC-B", "s1", b"[THINK]harbor-beta[/THINK]")

        self.assertEqual(router.drain_chunk("INC-A", "s1"), b"[THINK]east-alpha[/THINK]")
        self.assertEqual(router.drain_chunk("INC-B", "s1"), b"[THINK]harbor-beta[/THINK]")
        self.assertEqual(router.total_buffered_bytes, 0)

    def test_per_session_buffer_quota_raises_backpressure(self) -> None:
        router = AlarmStreamRouter(self.ledger, RouterQuotaConfig(max_session_buffer_bytes=64, max_total_buffer_bytes=256))
        router.open_session("INC-Q1", "s1", "east_zone", alarm_grade=2)
        router.ingest_chunk("INC-Q1", "s1", b"a" * 40)

        with self.assertRaises(StreamBackpressureError) as ctx:
            router.ingest_chunk("INC-Q1", "s1", b"b" * 30)
        self.assertEqual(ctx.exception.reason, BackpressureReason.SESSION_BUFFER_OVERFLOW)

        # Unread bytes remain intact after backpressure rejection
        self.assertEqual(router.drain_chunk("INC-Q1", "s1"), b"a" * 40)

    def test_global_router_memory_cap_protects_other_sessions(self) -> None:
        router = AlarmStreamRouter(self.ledger, RouterQuotaConfig(max_session_buffer_bytes=64, max_total_buffer_bytes=96))
        router.open_session("INC-G1", "s1", "east_zone", alarm_grade=2)
        router.open_session("INC-G2", "s1", "harbor_chem", alarm_grade=3)

        router.ingest_chunk("INC-G1", "s1", b"x" * 60)
        with self.assertRaises(StreamBackpressureError) as ctx:
            router.ingest_chunk("INC-G2", "s1", b"y" * 40)
        self.assertEqual(ctx.exception.reason, BackpressureReason.ROUTER_MEMORY_LIMIT)

        # Draining G1 frees global quota so G2 can ingest cleanly
        self.assertEqual(len(router.drain_chunk("INC-G1", "s1")), 60)
        receipt = router.ingest_chunk("INC-G2", "s1", b"y" * 40)
        self.assertEqual(receipt.accepted_bytes, 40)

    def test_plan_upgrade_flags_stale_session_until_rebind(self) -> None:
        router = AlarmStreamRouter(self.ledger)
        snap = router.open_session("INC-P1", "s1", "harbor_chem", alarm_grade=4)
        self.assertEqual(snap.bound_plan_version, "v1")
        self.assertEqual(snap.bound_epoch, 1)

        self.ledger.publish_plan_version("v2")
        receipt = router.ingest_chunk("INC-P1", "s1", b"[THINK]check")
        self.assertTrue(receipt.stale_version_detected)

        rebound = router.sync_session_plan("INC-P1", "s1")
        self.assertEqual(rebound.bound_plan_version, "v2")
        self.assertEqual(rebound.bound_epoch, 2)
        self.assertFalse(rebound.stale_version)

    def test_close_session_releases_unread_quota_and_rejects_writes(self) -> None:
        router = AlarmStreamRouter(self.ledger, RouterQuotaConfig(max_session_buffer_bytes=128, max_total_buffer_bytes=256))
        router.open_session("INC-C1", "s1", "east_zone", alarm_grade=2)
        router.ingest_chunk("INC-C1", "s1", b"pending-bytes")
        self.assertEqual(router.total_buffered_bytes, 13)

        closed = router.close_session("INC-C1", "s1")
        self.assertTrue(closed.closed)
        self.assertEqual(router.total_buffered_bytes, 0)

        with self.assertRaises(StreamBackpressureError) as ctx:
            router.ingest_chunk("INC-C1", "s1", b"after-close")
        self.assertEqual(ctx.exception.reason, BackpressureReason.SESSION_CLOSED)


if __name__ == "__main__":
    unittest.main()
