"""Chunk-invariant character-by-character incremental lexer for bracket thought-action protocol."""

from __future__ import annotations

from enum import Enum

from fire_dispatch_fsm.utf8_incident_stitch.contracts import StitchedChunk

from .contracts import (
    ACTION_PROTOCOL_TAGS,
    BracketLexToken,
    KNOWN_PROTOCOL_TAGS,
    LexFaultCode,
    LexTokenKind,
    ScannerLimits,
)


class _ScanState(str, Enum):
    TEXT = "text"
    MAYBE_TAG = "maybe_tag"
    OPEN_NAME = "open_name"
    CLOSE_NAME = "close_name"
    ATTR_SEEK = "attr_seek"
    ATTR_KEY = "attr_key"
    ATTR_EQ_OR_NEXT = "attr_eq_or_next"
    ATTR_VAL_START = "attr_val_start"
    ATTR_VAL_UNQUOTED = "attr_val_unquoted"
    ATTR_VAL_QUOTED = "attr_val_quoted"
    PAYLOAD = "payload"
    PAYLOAD_MAYBE_TAG = "payload_maybe_tag"


def _is_tag_char(ch: str) -> bool:
    return ("A" <= ch <= "Z") or ("a" <= ch <= "z") or ("0" <= ch <= "9") or ch == "_"


def _is_attr_char(ch: str) -> bool:
    return _is_tag_char(ch) or ch in {"-", "."}


class BracketCommandScanner:
    """Deterministic incremental scanner handling split tags, escaped quotes, and embedded JSON."""

    def __init__(self, limits: ScannerLimits | None = None) -> None:
        self._limits = limits or ScannerLimits()
        self.reset()

    def reset(self) -> None:
        self._state = _ScanState.TEXT
        self._char_index = 0

        # Text segment accumulation (flushed strictly on deterministic content boundaries)
        self._text_buf: list[str] = []
        self._text_start = 0

        # Tag header state
        self._tag_start = 0
        self._tag_raw: list[str] = []
        self._tag_name_buf: list[str] = []
        self._is_close_tag = False
        self._attrs: list[tuple[str, str]] = []
        self._attr_key_buf: list[str] = []
        self._attr_val_buf: list[str] = []
        self._quote_char = ""
        self._escape_next = False

        # Action payload JSON-aware state
        self._active_action_tag: str = ""
        self._payload_buf: list[str] = []
        self._payload_start = 0
        self._json_in_string = False
        self._json_escape = False
        self._json_depth = 0
        self._json_max_depth = 0
        self._probe_buf: list[str] = []
        self._probe_start = 0

    @property
    def active_action_tag(self) -> str:
        return self._active_action_tag

    def abort_payload_and_resync(self) -> None:
        """Discard any in-flight action payload state while preserving the stream char cursor."""
        self._payload_buf.clear()
        self._probe_buf.clear()
        self._active_action_tag = ""
        self._json_in_string = False
        self._json_escape = False
        self._json_depth = 0
        self._json_max_depth = 0
        self._reset_tag_buffers()
        self._state = _ScanState.TEXT

    def feed_stitched(self, chunk: StitchedChunk, *, eof: bool = False) -> list[BracketLexToken]:
        """Consume a StitchedChunk from utf8_incident_stitch and emit lexical tokens."""
        return self.feed_text(chunk.text, eof=eof)

    def feed_text(self, text: str, *, eof: bool = False) -> list[BracketLexToken]:
        """Consume arbitrary decoded characters one-by-one to guarantee chunk-split invariance."""
        tokens: list[BracketLexToken] = []
        for ch in text:
            self._step_char(ch, tokens)
            self._char_index += 1
        if eof:
            self._finalize(tokens)
        return tokens

    def finish(self) -> list[BracketLexToken]:
        tokens: list[BracketLexToken] = []
        self._finalize(tokens)
        return tokens

    def _emit_text_if_any(self, tokens: list[BracketLexToken]) -> None:
        if not self._text_buf:
            return
        body = "".join(self._text_buf)
        tokens.append(
            BracketLexToken(
                kind=LexTokenKind.TEXT_SPAN,
                char_start=self._text_start,
                char_end=self._text_start + len(body),
                text=body,
            )
        )
        self._text_buf.clear()

    def _append_text_char(self, ch: str, pos: int, tokens: list[BracketLexToken]) -> None:
        if not self._text_buf:
            self._text_start = pos
        self._text_buf.append(ch)
        if ch in self._limits.clause_delimiters or len(self._text_buf) >= self._limits.text_emit_stride:
            self._emit_text_if_any(tokens)

    def _append_text_str(self, s: str, start_pos: int, tokens: list[BracketLexToken]) -> None:
        for offset, ch in enumerate(s):
            self._append_text_char(ch, start_pos + offset, tokens)

    def _reset_tag_buffers(self) -> None:
        self._tag_raw.clear()
        self._tag_name_buf.clear()
        self._attrs.clear()
        self._attr_key_buf.clear()
        self._attr_val_buf.clear()
        self._is_close_tag = False
        self._quote_char = ""
        self._escape_next = False

    def _enter_payload_mode(self, tag_name: str, start_pos: int) -> None:
        self._active_action_tag = tag_name
        self._payload_buf.clear()
        self._payload_start = start_pos
        self._json_in_string = False
        self._json_escape = False
        self._json_depth = 0
        self._json_max_depth = 0
        self._probe_buf.clear()
        self._state = _ScanState.PAYLOAD

    def _flush_payload_body(self, end_pos: int, tokens: list[BracketLexToken]) -> None:
        body = "".join(self._payload_buf)
        tokens.append(
            BracketLexToken(
                kind=LexTokenKind.PAYLOAD_BODY,
                tag_name=self._active_action_tag,
                text=body,
                char_start=self._payload_start,
                char_end=end_pos,
                json_max_depth=self._json_max_depth,
            )
        )
        self._payload_buf.clear()

    def _record_payload_char(self, ch: str) -> None:
        self._payload_buf.append(ch)
        if self._json_in_string:
            if self._json_escape:
                self._json_escape = False
            elif ch == "\\":
                self._json_escape = True
            elif ch == '"':
                self._json_in_string = False
        else:
            if ch == '"':
                self._json_in_string = True
            elif ch in "{[":
                self._json_depth += 1
                if self._json_depth > self._json_max_depth:
                    self._json_max_depth = self._json_depth
            elif ch in "}]":
                if self._json_depth > 0:
                    self._json_depth -= 1

    def _step_char(self, ch: str, tokens: list[BracketLexToken]) -> None:
        pos = self._char_index

        if self._state == _ScanState.TEXT:
            if ch == "[":
                self._reset_tag_buffers()
                self._tag_start = pos
                self._tag_raw.append(ch)
                self._state = _ScanState.MAYBE_TAG
            else:
                self._append_text_char(ch, pos, tokens)
            return

        if self._state == _ScanState.MAYBE_TAG:
            if ch == "/":
                self._is_close_tag = True
                self._tag_raw.append(ch)
                self._state = _ScanState.CLOSE_NAME
                return
            if ("A" <= ch <= "Z") or ("a" <= ch <= "z"):
                self._is_close_tag = False
                self._tag_raw.append(ch)
                self._tag_name_buf.append(ch)
                self._state = _ScanState.OPEN_NAME
                return
            # Not a protocol tag marker -> emit buffered '[' as plain text and re-process ch
            raw = "".join(self._tag_raw)
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            self._append_text_str(raw, self._tag_start, tokens)
            if ch == "[":
                self._tag_start = pos
                self._tag_raw.append(ch)
                self._state = _ScanState.MAYBE_TAG
            else:
                self._append_text_char(ch, pos, tokens)
            return

        if self._state == _ScanState.CLOSE_NAME:
            self._tag_raw.append(ch)
            if _is_tag_char(ch):
                self._tag_name_buf.append(ch)
                return
            if ch == "]":
                tag = "".join(self._tag_name_buf).upper()
                if tag in KNOWN_PROTOCOL_TAGS:
                    self._emit_text_if_any(tokens)
                    tokens.append(
                        BracketLexToken(
                            kind=LexTokenKind.CLOSE_TAG,
                            tag_name=tag,
                            char_start=self._tag_start,
                            char_end=pos + 1,
                        )
                    )
                    self._reset_tag_buffers()
                    self._state = _ScanState.TEXT
                    return
                raw = "".join(self._tag_raw)
                self._reset_tag_buffers()
                self._state = _ScanState.TEXT
                self._append_text_str(raw, self._tag_start, tokens)
                return
            # Malformed close tag (e.g., [/DISPATCH extra])
            tag = "".join(self._tag_name_buf).upper()
            raw = "".join(self._tag_raw)
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            if tag in KNOWN_PROTOCOL_TAGS:
                self._emit_text_if_any(tokens)
                tokens.append(
                    BracketLexToken(
                        kind=LexTokenKind.LEX_FAULT,
                        tag_name=tag,
                        text=raw,
                        char_start=self._tag_start,
                        char_end=pos + 1,
                        fault_code=LexFaultCode.MALFORMED_CLOSE_TAG,
                    )
                )
            else:
                self._append_text_str(raw, self._tag_start, tokens)
            return

        if self._state == _ScanState.OPEN_NAME:
            self._tag_raw.append(ch)
            if _is_tag_char(ch):
                self._tag_name_buf.append(ch)
                if len(self._tag_name_buf) > 32:
                    raw = "".join(self._tag_raw)
                    self._reset_tag_buffers()
                    self._state = _ScanState.TEXT
                    self._append_text_str(raw, self._tag_start, tokens)
                return
            tag = "".join(self._tag_name_buf).upper()
            if tag not in KNOWN_PROTOCOL_TAGS:
                if ch == "[":
                    raw_prefix = "".join(self._tag_raw[:-1])
                    self._reset_tag_buffers()
                    self._append_text_str(raw_prefix, self._tag_start, tokens)
                    self._tag_start = pos
                    self._tag_raw.append("[")
                    self._state = _ScanState.MAYBE_TAG
                    return
                raw = "".join(self._tag_raw)
                self._reset_tag_buffers()
                self._state = _ScanState.TEXT
                self._append_text_str(raw, self._tag_start, tokens)
                return
            if ch == "]":
                self._finish_open_tag(tag, pos + 1, tokens)
                return
            if ch in " \t":
                self._state = _ScanState.ATTR_SEEK
                return
            # Unexpected separator right after known tag name
            self._emit_text_if_any(tokens)
            tokens.append(
                BracketLexToken(
                    kind=LexTokenKind.LEX_FAULT,
                    tag_name=tag,
                    text="".join(self._tag_raw),
                    char_start=self._tag_start,
                    char_end=pos + 1,
                    fault_code=LexFaultCode.UNCLOSED_TAG_HEADER,
                )
            )
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            return

        if self._state in {
            _ScanState.ATTR_SEEK,
            _ScanState.ATTR_KEY,
            _ScanState.ATTR_EQ_OR_NEXT,
            _ScanState.ATTR_VAL_START,
            _ScanState.ATTR_VAL_UNQUOTED,
            _ScanState.ATTR_VAL_QUOTED,
        }:
            self._step_attr_char(ch, pos, tokens)
            return

        if self._state == _ScanState.PAYLOAD:
            self._step_payload_char(ch, pos, tokens)
            return

        if self._state == _ScanState.PAYLOAD_MAYBE_TAG:
            self._step_payload_probe_char(ch, pos, tokens)
            return

    def _finish_open_tag(self, tag: str, end_pos: int, tokens: list[BracketLexToken]) -> None:
        self._emit_text_if_any(tokens)
        tokens.append(
            BracketLexToken(
                kind=LexTokenKind.OPEN_TAG,
                tag_name=tag,
                attributes=tuple(self._attrs),
                char_start=self._tag_start,
                char_end=end_pos,
            )
        )
        self._reset_tag_buffers()
        if tag in ACTION_PROTOCOL_TAGS:
            self._enter_payload_mode(tag, end_pos)
        else:
            self._state = _ScanState.TEXT

    def _step_attr_char(self, ch: str, pos: int, tokens: list[BracketLexToken]) -> None:
        self._tag_raw.append(ch)
        tag = "".join(self._tag_name_buf).upper()
        if len(self._tag_raw) > self._limits.max_tag_header_chars:
            self._emit_text_if_any(tokens)
            tokens.append(
                BracketLexToken(
                    kind=LexTokenKind.LEX_FAULT,
                    tag_name=tag,
                    text="".join(self._tag_raw),
                    char_start=self._tag_start,
                    char_end=pos + 1,
                    fault_code=LexFaultCode.TAG_HEADER_OVERFLOW,
                )
            )
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            return

        if self._state == _ScanState.ATTR_SEEK:
            if ch in " \t":
                return
            if ch == "]":
                self._finish_open_tag(tag, pos + 1, tokens)
                return
            if ch == "\n":
                self._emit_text_if_any(tokens)
                tokens.append(
                    BracketLexToken(
                        kind=LexTokenKind.LEX_FAULT,
                        tag_name=tag,
                        text="".join(self._tag_raw),
                        char_start=self._tag_start,
                        char_end=pos + 1,
                        fault_code=LexFaultCode.UNCLOSED_TAG_HEADER,
                    )
                )
                self._reset_tag_buffers()
                self._state = _ScanState.TEXT
                return
            if _is_attr_char(ch):
                self._attr_key_buf = [ch]
                self._state = _ScanState.ATTR_KEY
                return
            self._emit_text_if_any(tokens)
            tokens.append(
                BracketLexToken(
                    kind=LexTokenKind.LEX_FAULT,
                    tag_name=tag,
                    text="".join(self._tag_raw),
                    char_start=self._tag_start,
                    char_end=pos + 1,
                    fault_code=LexFaultCode.UNCLOSED_TAG_HEADER,
                )
            )
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            return

        if self._state == _ScanState.ATTR_KEY:
            if _is_attr_char(ch):
                self._attr_key_buf.append(ch)
                return
            if ch == "=":
                self._attr_val_buf.clear()
                self._state = _ScanState.ATTR_VAL_START
                return
            if ch in " \t":
                self._state = _ScanState.ATTR_EQ_OR_NEXT
                return
            if ch == "]":
                self._attrs.append(("".join(self._attr_key_buf).lower(), "true"))
                self._attr_key_buf.clear()
                self._finish_open_tag(tag, pos + 1, tokens)
                return
            self._emit_text_if_any(tokens)
            tokens.append(
                BracketLexToken(
                    kind=LexTokenKind.LEX_FAULT,
                    tag_name=tag,
                    text="".join(self._tag_raw),
                    char_start=self._tag_start,
                    char_end=pos + 1,
                    fault_code=LexFaultCode.UNCLOSED_TAG_HEADER,
                )
            )
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            return

        if self._state == _ScanState.ATTR_EQ_OR_NEXT:
            if ch in " \t":
                return
            if ch == "=":
                self._attr_val_buf.clear()
                self._state = _ScanState.ATTR_VAL_START
                return
            self._attrs.append(("".join(self._attr_key_buf).lower(), "true"))
            self._attr_key_buf.clear()
            if ch == "]":
                self._finish_open_tag(tag, pos + 1, tokens)
                return
            if _is_attr_char(ch):
                self._attr_key_buf = [ch]
                self._state = _ScanState.ATTR_KEY
                return
            self._state = _ScanState.ATTR_SEEK
            return

        if self._state == _ScanState.ATTR_VAL_START:
            if ch in " \t":
                return
            if ch in {'"', "'"}:
                self._quote_char = ch
                self._escape_next = False
                self._state = _ScanState.ATTR_VAL_QUOTED
                return
            if ch == "]":
                self._attrs.append(("".join(self._attr_key_buf).lower(), ""))
                self._attr_key_buf.clear()
                self._finish_open_tag(tag, pos + 1, tokens)
                return
            self._attr_val_buf = [ch]
            self._state = _ScanState.ATTR_VAL_UNQUOTED
            return

        if self._state == _ScanState.ATTR_VAL_UNQUOTED:
            if ch in " \t":
                self._attrs.append(("".join(self._attr_key_buf).lower(), "".join(self._attr_val_buf)))
                self._attr_key_buf.clear()
                self._attr_val_buf.clear()
                self._state = _ScanState.ATTR_SEEK
                return
            if ch == "]":
                self._attrs.append(("".join(self._attr_key_buf).lower(), "".join(self._attr_val_buf)))
                self._attr_key_buf.clear()
                self._attr_val_buf.clear()
                self._finish_open_tag(tag, pos + 1, tokens)
                return
            if ch == "\n":
                self._emit_text_if_any(tokens)
                tokens.append(
                    BracketLexToken(
                        kind=LexTokenKind.LEX_FAULT,
                        tag_name=tag,
                        text="".join(self._tag_raw),
                        char_start=self._tag_start,
                        char_end=pos + 1,
                        fault_code=LexFaultCode.UNCLOSED_TAG_HEADER,
                    )
                )
                self._reset_tag_buffers()
                self._state = _ScanState.TEXT
                return
            self._attr_val_buf.append(ch)
            return

        if self._state == _ScanState.ATTR_VAL_QUOTED:
            if self._escape_next:
                escape_map = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "'": "'", "\\": "\\", "]": "]"}
                self._attr_val_buf.append(escape_map.get(ch, ch))
                self._escape_next = False
                return
            if ch == "\\":
                self._escape_next = True
                return
            if ch == self._quote_char:
                self._attrs.append(("".join(self._attr_key_buf).lower(), "".join(self._attr_val_buf)))
                self._attr_key_buf.clear()
                self._attr_val_buf.clear()
                self._quote_char = ""
                self._state = _ScanState.ATTR_SEEK
                return
            self._attr_val_buf.append(ch)
            return

    def _step_payload_char(self, ch: str, pos: int, tokens: list[BracketLexToken]) -> None:
        if len(self._payload_buf) >= self._limits.max_payload_chars:
            tokens.append(
                BracketLexToken(
                    kind=LexTokenKind.LEX_FAULT,
                    tag_name=self._active_action_tag,
                    text="".join(self._payload_buf[:256]),
                    char_start=self._payload_start,
                    char_end=pos + 1,
                    fault_code=LexFaultCode.PAYLOAD_OVERFLOW,
                )
            )
            self._payload_buf.clear()
            self._active_action_tag = ""
            self._state = _ScanState.TEXT
            return

        if not self._json_in_string and ch == "[":
            self._probe_buf = ["["]
            self._probe_start = pos
            self._state = _ScanState.PAYLOAD_MAYBE_TAG
            return

        self._record_payload_char(ch)

    def _step_payload_probe_char(self, ch: str, pos: int, tokens: list[BracketLexToken]) -> None:
        # Decide whether '[' outside a JSON string begins [/TAG] or a new top-level [PROTOCOL_TAG ...]
        self._probe_buf.append(ch)
        probe_len = len(self._probe_buf)

        if probe_len == 2:
            if ch == "/" or ("A" <= ch <= "Z") or ("a" <= ch <= "z"):
                return
            # Plain JSON array start (e.g., '[{', '["', '[1', '[]') or nested '['
            self._flush_or_reprobe(ch, pos)
            return

        if self._probe_buf[1] == "/":
            # Checking potential closing tag [/TAG]
            if _is_tag_char(ch) and probe_len <= 34:
                return
            if ch == "]":
                close_name = "".join(self._probe_buf[2:-1]).upper()
                if close_name in KNOWN_PROTOCOL_TAGS:
                    self._flush_payload_body(self._probe_start, tokens)
                    tokens.append(
                        BracketLexToken(
                            kind=LexTokenKind.CLOSE_TAG,
                            tag_name=close_name,
                            char_start=self._probe_start,
                            char_end=pos + 1,
                        )
                    )
                    self._probe_buf.clear()
                    self._active_action_tag = ""
                    self._state = _ScanState.TEXT
                    return
            self._flush_or_reprobe(ch, pos)
            return

        # Checking potential nested/unclosed recovery opening tag [TAG ...]
        if _is_tag_char(ch) and probe_len <= 34:
            return
        candidate_name = "".join(self._probe_buf[1:-1]).upper()
        if candidate_name in KNOWN_PROTOCOL_TAGS and ch in {"]", " ", "\t"}:
            # Flush truncated previous action payload, then transition into open tag header parsing
            self._flush_payload_body(self._probe_start, tokens)
            self._active_action_tag = ""
            raw_probe = "".join(self._probe_buf)
            self._probe_buf.clear()
            self._reset_tag_buffers()
            self._tag_start = self._probe_start
            self._tag_raw = list(raw_probe)
            self._tag_name_buf = list(candidate_name)
            if ch == "]":
                self._finish_open_tag(candidate_name, pos + 1, tokens)
            else:
                self._state = _ScanState.ATTR_SEEK
            return

        self._flush_or_reprobe(ch, pos)

    def _flush_or_reprobe(self, ch: str, pos: int) -> None:
        if ch == "[":
            prefix = self._probe_buf[:-1]
            self._probe_buf = ["["]
            self._probe_start = pos
            for item in prefix:
                self._record_payload_char(item)
            return
        self._flush_probe_to_payload()

    def _flush_probe_to_payload(self) -> None:
        chars = self._probe_buf
        self._probe_buf = []
        self._state = _ScanState.PAYLOAD
        for item in chars:
            self._record_payload_char(item)

    def _finalize(self, tokens: list[BracketLexToken]) -> None:
        end_pos = self._char_index
        if self._state == _ScanState.TEXT:
            self._emit_text_if_any(tokens)
            return
        if self._state == _ScanState.MAYBE_TAG:
            self._append_text_str("".join(self._tag_raw), self._tag_start, tokens)
            self._emit_text_if_any(tokens)
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            return
        if self._state in {
            _ScanState.OPEN_NAME,
            _ScanState.CLOSE_NAME,
            _ScanState.ATTR_SEEK,
            _ScanState.ATTR_KEY,
            _ScanState.ATTR_EQ_OR_NEXT,
            _ScanState.ATTR_VAL_START,
            _ScanState.ATTR_VAL_UNQUOTED,
            _ScanState.ATTR_VAL_QUOTED,
        }:
            tag = "".join(self._tag_name_buf).upper()
            fault = (
                LexFaultCode.UNTERMINATED_ATTR_QUOTE
                if self._state == _ScanState.ATTR_VAL_QUOTED
                else LexFaultCode.UNCLOSED_TAG_HEADER
            )
            self._emit_text_if_any(tokens)
            tokens.append(
                BracketLexToken(
                    kind=LexTokenKind.LEX_FAULT,
                    tag_name=tag,
                    text="".join(self._tag_raw),
                    char_start=self._tag_start,
                    char_end=end_pos,
                    fault_code=fault,
                )
            )
            self._reset_tag_buffers()
            self._state = _ScanState.TEXT
            return
        if self._state in {_ScanState.PAYLOAD, _ScanState.PAYLOAD_MAYBE_TAG}:
            if self._probe_buf:
                self._flush_probe_to_payload()
            if self._json_in_string:
                tokens.append(
                    BracketLexToken(
                        kind=LexTokenKind.LEX_FAULT,
                        tag_name=self._active_action_tag,
                        text="".join(self._payload_buf),
                        char_start=self._payload_start,
                        char_end=end_pos,
                        fault_code=LexFaultCode.TRUNCATED_JSON_STRING,
                    )
                )
            else:
                self._flush_payload_body(end_pos, tokens)
            self._active_action_tag = ""
            self._state = _ScanState.TEXT
