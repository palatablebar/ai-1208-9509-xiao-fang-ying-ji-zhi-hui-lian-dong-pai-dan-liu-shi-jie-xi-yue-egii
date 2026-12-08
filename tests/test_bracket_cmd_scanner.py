"""Unit tests for the incremental bracket command lexical scanner."""

from __future__ import annotations

import random
import unittest

from fire_dispatch_fsm.bracket_cmd_scanner import (
    BracketCommandScanner,
    LexFaultCode,
    LexTokenKind,
    ScannerLimits,
)


class TestBracketCmdScanner(unittest.TestCase):
    def test_byte_random_whole_chunk_token_equivalence(self) -> None:
        stream = (
            "[THINK stage=assess]储罐区火势向东蔓延。需立即调派水罐车。[/THINK]"
            '[DISPATCH level=2 commander=BATTALION_CHIEF note="南门\\"1号\\"[区]" key=k-01]'
            '{"station":"特勤一站","note":"字面[/DISPATCH]不可提前截断","vehicles":[{"category":"pumper","count":2}]}'
            "[/DISPATCH]"
            "[BRIEF]首战力量已发车。[/BRIEF]"
        )

        whole_tokens = BracketCommandScanner().feed_text(stream, eof=True)

        # 1-character at a time
        sc_one = BracketCommandScanner()
        one_tokens = []
        for idx, ch in enumerate(stream):
            one_tokens.extend(sc_one.feed_text(ch, eof=(idx == len(stream) - 1)))
        self.assertEqual(one_tokens, whole_tokens)

        # Seeded random chunk sizes 1..13 chars
        rng = random.Random(2026)
        for _ in range(12):
            sc_rand = BracketCommandScanner()
            rand_tokens = []
            pos = 0
            while pos < len(stream):
                step = rng.randint(1, 13)
                end = min(len(stream), pos + step)
                rand_tokens.extend(sc_rand.feed_text(stream[pos:end], eof=(end == len(stream))))
                pos = end
            self.assertEqual(rand_tokens, whole_tokens)

    def test_quoted_escaped_attributes_split_across_bytes(self) -> None:
        stream = r'''[DISPATCH level=3 commander="DETACHMENT_DUTY" note="罐区\"[东侧]\"\\通道" urgent]{"ok":1}[/DISPATCH]'''
        sc = BracketCommandScanner()
        tokens = []
        for idx, ch in enumerate(stream):
            tokens.extend(sc.feed_text(ch, eof=(idx == len(stream) - 1)))

        open_tok = next(t for t in tokens if t.kind == LexTokenKind.OPEN_TAG)
        attrs = open_tok.attr_dict
        self.assertEqual(open_tok.tag_name, "DISPATCH")
        self.assertEqual(attrs["level"], "3")
        self.assertEqual(attrs["commander"], "DETACHMENT_DUTY")
        self.assertEqual(attrs["note"], '罐区"[东侧]"\\通道')
        self.assertEqual(attrs["urgent"], "true")

    def test_closing_tag_inside_json_string_ignored_as_payload(self) -> None:
        stream = (
            "[DISPATCH level=2]"
            '{"station":"北站","alert":"切勿误触发[/DISPATCH]或\\"[/DISPATCH]\\""}'
            "[/DISPATCH]"
        )
        tokens = BracketCommandScanner().feed_text(stream, eof=True)
        payloads = [t for t in tokens if t.kind == LexTokenKind.PAYLOAD_BODY]
        closes = [t for t in tokens if t.kind == LexTokenKind.CLOSE_TAG]
        self.assertEqual(len(payloads), 1)
        self.assertIn("[/DISPATCH]", payloads[0].text)
        self.assertEqual(len(closes), 1)
        self.assertEqual(closes[0].tag_name, "DISPATCH")

    def test_plain_prose_brackets_not_misread_as_protocol_tags(self) -> None:
        stream = "[THINK]现场标注[1号罐]与[CUSTOM_TAG]维持普通文本。[/THINK]"
        tokens = BracketCommandScanner().feed_text(stream, eof=True)
        text = "".join(t.text for t in tokens if t.kind == LexTokenKind.TEXT_SPAN)
        self.assertEqual(text, "现场标注[1号罐]与[CUSTOM_TAG]维持普通文本。")
        self.assertEqual(sum(1 for t in tokens if t.kind == LexTokenKind.OPEN_TAG), 1)
        self.assertEqual(sum(1 for t in tokens if t.kind == LexTokenKind.CLOSE_TAG), 1)

    def test_unclosed_action_resyncs_on_next_open_tag(self) -> None:
        stream = (
            '[DISPATCH level=2]{"station":"断帧未闭合"'
            '[DISPATCH level=2 key=next]{"station":"正常帧"}[/DISPATCH]'
        )
        tokens = BracketCommandScanner().feed_text(stream, eof=True)
        opens = [t for t in tokens if t.kind == LexTokenKind.OPEN_TAG]
        payloads = [t for t in tokens if t.kind == LexTokenKind.PAYLOAD_BODY]
        self.assertEqual(len(opens), 2)
        self.assertEqual(opens[1].attr_dict.get("key"), "next")
        self.assertEqual(len(payloads), 2)
        self.assertEqual(payloads[1].text, '{"station":"正常帧"}')

    def test_unterminated_quote_and_header_overflow_emit_lex_fault(self) -> None:
        sc1 = BracketCommandScanner()
        t1 = sc1.feed_text('[DISPATCH note="unclosed quote', eof=True)
        self.assertTrue(any(t.fault_code == LexFaultCode.UNTERMINATED_ATTR_QUOTE for t in t1))

        sc2 = BracketCommandScanner(ScannerLimits(max_tag_header_chars=24))
        t2 = sc2.feed_text("[DISPATCH a=111111111111111111111111111111]", eof=True)
        self.assertTrue(any(t.fault_code == LexFaultCode.TAG_HEADER_OVERFLOW for t in t2))


if __name__ == "__main__":
    unittest.main()
