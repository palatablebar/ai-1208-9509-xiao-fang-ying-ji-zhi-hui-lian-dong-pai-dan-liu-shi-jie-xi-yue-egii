"""Unit tests for incremental UTF-8/GB18030 stitching and character-offset alignment."""

from __future__ import annotations

import random
import unittest

from fire_dispatch_fsm.utf8_incident_stitch import (
    RecoveryAction,
    Utf8IncidentStitcher,
    normalize_with_offset_map,
)


class TestUtf8IncidentStitch(unittest.TestCase):
    def test_split_utf8_bom_stripped_cleanly(self) -> None:
        raw = b"\xef\xbb\xbf[DISPATCH level=2]"
        stitcher_1b = Utf8IncidentStitcher()
        out_1b = []
        recs_1b = []
        positions_1b = []
        for idx, b in enumerate(raw):
            chunk = stitcher_1b.feed(bytes([b]), eof=(idx == len(raw) - 1))
            out_1b.append(chunk.text)
            recs_1b.extend(chunk.recoveries)
            positions_1b.extend(chunk.positions)

        stitcher_all = Utf8IncidentStitcher()
        chunk_all = stitcher_all.feed(raw, eof=True)

        self.assertEqual("".join(out_1b), "[DISPATCH level=2]")
        self.assertEqual(chunk_all.text, "[DISPATCH level=2]")
        self.assertEqual(stitcher_1b.bom_stripped_bytes, 3)
        self.assertEqual(stitcher_all.bom_stripped_bytes, 3)
        self.assertEqual(len(recs_1b), 1)
        self.assertEqual(recs_1b[0].action, RecoveryAction.BOM_STRIPPED)
        self.assertEqual(positions_1b[0].byte_start, 3)
        self.assertEqual(positions_1b[0].char_index, 0)
        self.assertEqual(positions_1b, list(chunk_all.positions))

    def test_cjk_emoji_combining_cross_chunk_offset_alignment(self) -> None:
        raw_text = "临港石化路２０３号🚒消防员👨‍🚒Café\u0301南门"
        raw_bytes = raw_text.encode("utf-8")

        stitcher = Utf8IncidentStitcher()
        pieces = []
        positions = []
        for idx, b in enumerate(raw_bytes):
            chunk = stitcher.feed(bytes([b]), eof=(idx == len(raw_bytes) - 1))
            pieces.append(chunk.text)
            positions.extend(chunk.positions)

        reconstructed = "".join(pieces)
        self.assertEqual(reconstructed, raw_text)
        self.assertEqual(len(positions), len(raw_text))
        for pos in positions:
            self.assertEqual(raw_bytes[pos.byte_start : pos.byte_end].decode("utf-8"), pos.char)

        aligned = normalize_with_offset_map(reconstructed)
        num_idx = aligned.normalized_text.index("203")
        self.assertEqual(aligned.slice_raw(num_idx, num_idx + 3), "２０３")
        firefighter_idx = aligned.normalized_text.index("👨‍🚒")
        self.assertEqual(
            aligned.slice_raw(firefighter_idx, firefighter_idx + len("👨‍🚒")),
            "👨‍🚒",
        )

    def test_mixed_gb18030_and_invalid_continuation_recovery(self) -> None:
        gb_addr = "化工区北门".encode("gb18030")
        raw = b"[BRIEF]" + gb_addr + b"\xff" + "安全撤离".encode("utf-8") + b"[/BRIEF]"

        # 1-byte split vs whole buffer must decode identically without crashing
        s_byte = Utf8IncidentStitcher(allow_gb18030_fallback=True)
        txt_byte = []
        rec_byte = []
        for idx, b in enumerate(raw):
            c = s_byte.feed(bytes([b]), eof=(idx == len(raw) - 1))
            txt_byte.append(c.text)
            rec_byte.extend(c.recoveries)

        s_whole = Utf8IncidentStitcher(allow_gb18030_fallback=True)
        c_whole = s_whole.feed(raw, eof=True)

        self.assertEqual("".join(txt_byte), c_whole.text)
        self.assertIn("化工区北门", c_whole.text)
        self.assertIn("安全撤离", c_whole.text)
        self.assertIn("\ufffd", c_whole.text)
        self.assertTrue(any(r.action == RecoveryAction.GB18030_RECOVERED for r in rec_byte))
        self.assertTrue(any(r.action == RecoveryAction.REPLACEMENT_CHAR for r in rec_byte))

    def test_truncated_multibyte_at_eof_emits_replacement(self) -> None:
        # Take only first 2 bytes of a 4-byte emoji '🚒' (\xf0\x9f\x9a\x92)
        truncated = "火警".encode("utf-8") + b"\xf0\x9f"
        stitcher = Utf8IncidentStitcher()
        c1 = stitcher.feed(truncated, eof=False)
        self.assertEqual(c1.text, "火警")
        c2 = stitcher.finish()
        self.assertEqual(c2.text, "\ufffd")
        self.assertEqual(len(c2.recoveries), 1)
        self.assertEqual(c2.recoveries[0].action, RecoveryAction.TRUNCATED_EOF_BYTES)

    def test_nfkc_normalization_preserves_raw_grapheme_slices(self) -> None:
        source = "［Ａ区］３号储罐e\u0301温度８５℃"
        aligned = normalize_with_offset_map(source)
        self.assertIn("[A区]3号储罐", aligned.normalized_text)
        start = aligned.normalized_text.index("3号")
        self.assertEqual(aligned.slice_raw(start, start + 2), "３号")
        temp_start = aligned.normalized_text.index("85")
        self.assertEqual(aligned.slice_raw(temp_start, temp_start + 2), "８５")

    def test_byte_random_whole_stitch_equivalence(self) -> None:
        payload = (
            b"\xef\xbb\xbf"
            + "[THINK]东区储罐🔥温度骤升；".encode("utf-8")
            + "东区消防".encode("gb18030")
            + '[/THINK][DISPATCH]{"addr":"南门🚒"}[/DISPATCH]'.encode("utf-8")
        )
        whole = Utf8IncidentStitcher().feed(payload, eof=True)
        rng = random.Random(9509)
        for _ in range(10):
            st = Utf8IncidentStitcher()
            text_parts = []
            pos_all = []
            off = 0
            while off < len(payload):
                step = rng.randint(1, 9)
                end = min(len(payload), off + step)
                ch = st.feed(payload[off:end], eof=(end == len(payload)))
                text_parts.append(ch.text)
                pos_all.extend(ch.positions)
                off = end
            self.assertEqual("".join(text_parts), whole.text)
            self.assertEqual(pos_all, list(whole.positions))


if __name__ == "__main__":
    unittest.main()
