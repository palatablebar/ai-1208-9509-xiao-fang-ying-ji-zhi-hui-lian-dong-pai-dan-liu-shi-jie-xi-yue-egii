"""Incremental byte-boundary UTF-8/GB18030 decoder and NFKC character-offset aligner."""

from __future__ import annotations

import unicodedata

from .contracts import (
    CharPosition,
    EncodingRecoveryEvent,
    NormalizedSpanAlignment,
    RecoveryAction,
    StitchedChunk,
)

_UTF8_BOM = b"\xef\xbb\xbf"


def _expected_utf8_length(lead: int) -> int:
    if lead < 0x80:
        return 1
    if 0xC2 <= lead <= 0xDF:
        return 2
    if 0xE0 <= lead <= 0xEF:
        return 3
    if 0xF0 <= lead <= 0xF4:
        return 4
    return 0


def _valid_utf8_continuation(lead: int, pos: int, byte_val: int) -> bool:
    if pos == 1:
        if lead == 0xE0:
            return 0xA0 <= byte_val <= 0xBF
        if lead == 0xED:
            return 0x80 <= byte_val <= 0x9F
        if lead == 0xF0:
            return 0x90 <= byte_val <= 0xBF
        if lead == 0xF4:
            return 0x80 <= byte_val <= 0x8F
    return 0x80 <= byte_val <= 0xBF


def normalize_with_offset_map(raw_text: str) -> NormalizedSpanAlignment:
    """Apply NFKC normalization while keeping exact [raw_start, raw_end) spans for every character."""
    norm_chars: list[str] = []
    orig_spans: list[tuple[int, int]] = []
    idx = 0
    total = len(raw_text)
    while idx < total:
        # Group combining marks and ZWJ emoji clusters so grapheme boundaries never split awkwardly
        end = idx + 1
        while end < total:
            ch = raw_text[end]
            cat = unicodedata.category(ch)
            if cat in {"Mn", "Mc", "Me"} or ch in {"\ufe0f", "\ufe0e"}:
                end += 1
            elif ch == "\u200d" and end + 1 < total:
                end += 2
            else:
                break
        cluster = raw_text[idx:end]
        normalized_cluster = unicodedata.normalize("NFKC", cluster)
        if not normalized_cluster:
            idx = end
            continue
        for ch in normalized_cluster:
            norm_chars.append(ch)
            orig_spans.append((idx, end))
        idx = end
    return NormalizedSpanAlignment(
        raw_text=raw_text,
        normalized_text="".join(norm_chars),
        orig_spans=tuple(orig_spans),
    )


class Utf8IncidentStitcher:
    """Chunk-invariant incremental UTF-8 decoder with split-BOM strip and GB18030 fallback."""

    def __init__(self, *, allow_gb18030_fallback: bool = True, max_pending_bytes: int = 32) -> None:
        self._allow_gb18030 = allow_gb18030_fallback
        self._max_pending = max(8, max_pending_bytes)
        self._pending = bytearray()
        self._stream_started = False
        self._bom_checked = False
        self._byte_cursor = 0
        self._char_cursor = 0
        self._total_recoveries = 0
        self._bom_stripped_bytes = 0

    @property
    def byte_cursor(self) -> int:
        return self._byte_cursor

    @property
    def char_cursor(self) -> int:
        return self._char_cursor

    @property
    def bom_stripped_bytes(self) -> int:
        return self._bom_stripped_bytes

    @property
    def total_recoveries(self) -> int:
        return self._total_recoveries

    def reset(self) -> None:
        self._pending.clear()
        self._stream_started = False
        self._bom_checked = False
        self._byte_cursor = 0
        self._char_cursor = 0
        self._total_recoveries = 0
        self._bom_stripped_bytes = 0

    def feed(
        self,
        chunk: bytes | bytearray | memoryview,
        *,
        eof: bool = False,
        collect_positions: bool = True,
    ) -> StitchedChunk:
        """Consume arbitrary raw bytes and return decoded text with exact byte/char spans."""
        if chunk:
            self._pending.extend(bytes(chunk))
            self._stream_started = True
        return self._drain(eof=eof, collect_positions=collect_positions)

    def finish(self, *, collect_positions: bool = True) -> StitchedChunk:
        """Flush any trailing incomplete multi-byte bytes at EOF."""
        return self._drain(eof=True, collect_positions=collect_positions)

    def _drain(self, *, eof: bool, collect_positions: bool = True) -> StitchedChunk:
        chars: list[str] = []
        positions: list[CharPosition] = []
        byte_ends: list[int] = []
        recoveries: list[EncodingRecoveryEvent] = []
        start_char = self._char_cursor
        start_byte = self._byte_cursor

        # Step 1: Deterministic split-BOM inspection at absolute stream byte 0
        if not self._bom_checked:
            if len(self._pending) == 0:
                if eof:
                    self._bom_checked = True
            else:
                prefix_len = min(len(self._pending), 3)
                if bytes(self._pending[:prefix_len]) == _UTF8_BOM[:prefix_len]:
                    if len(self._pending) < 3 and not eof:
                        return StitchedChunk(
                            text="",
                            char_start=start_char,
                            char_end=start_char,
                            byte_start=start_byte,
                            byte_end=start_byte,
                        )
                    if len(self._pending) >= 3 and bytes(self._pending[:3]) == _UTF8_BOM:
                        del self._pending[:3]
                        self._bom_checked = True
                        self._bom_stripped_bytes = 3
                        recoveries.append(
                            EncodingRecoveryEvent(
                                action=RecoveryAction.BOM_STRIPPED,
                                byte_start=self._byte_cursor,
                                byte_end=self._byte_cursor + 3,
                                char_index=self._char_cursor,
                                raw_hex="efbbbf",
                                decoded_text="",
                            )
                        )
                        self._byte_cursor += 3
                        self._total_recoveries += 1
                    else:
                        self._bom_checked = True
                else:
                    self._bom_checked = True

        # Step 2: Incremental byte-by-byte UTF-8 state machine with deterministic GB18030 recovery
        cursor = 0
        buf = self._pending
        buf_len = len(buf)

        while cursor < buf_len:
            b0 = buf[cursor]
            if b0 < 0x80:
                if not collect_positions:
                    run_start = cursor
                    while cursor < buf_len and buf[cursor] < 0x80:
                        cursor += 1
                    run_len = cursor - run_start
                    chars.append(bytes(buf[run_start:cursor]).decode("ascii"))
                    byte_ends.extend(range(self._byte_cursor + 1, self._byte_cursor + run_len + 1))
                    self._char_cursor += run_len
                    self._byte_cursor += run_len
                    continue
                ch = chr(b0)
                chars.append(ch)
                next_byte = self._byte_cursor + 1
                byte_ends.append(next_byte)
                positions.append(CharPosition(ch, self._char_cursor, self._byte_cursor, next_byte))
                self._char_cursor += 1
                self._byte_cursor = next_byte
                cursor += 1
                continue

            utf8_len = _expected_utf8_length(b0)
            if utf8_len >= 2:
                valid_prefix = True
                check_end = min(buf_len - cursor, utf8_len)
                for offset in range(1, check_end):
                    if not _valid_utf8_continuation(b0, offset, buf[cursor + offset]):
                        valid_prefix = False
                        break
                if valid_prefix:
                    if check_end < utf8_len:
                        if not eof:
                            break
                        # Truncated UTF-8 sequence at EOF
                        raw_tail = bytes(buf[cursor:buf_len])
                        ch = "\ufffd"
                        chars.append(ch)
                        next_byte = self._byte_cursor + len(raw_tail)
                        byte_ends.append(next_byte)
                        if collect_positions:
                            positions.append(CharPosition(ch, self._char_cursor, self._byte_cursor, next_byte))
                        recoveries.append(
                            EncodingRecoveryEvent(
                                action=RecoveryAction.TRUNCATED_EOF_BYTES,
                                byte_start=self._byte_cursor,
                                byte_end=next_byte,
                                char_index=self._char_cursor,
                                raw_hex=raw_tail.hex(),
                                decoded_text=ch,
                            )
                        )
                        self._char_cursor += 1
                        self._byte_cursor = next_byte
                        self._total_recoveries += 1
                        cursor = buf_len
                        break
                    seq = bytes(buf[cursor : cursor + utf8_len])
                    ch = seq.decode("utf-8")
                    chars.append(ch)
                    next_byte = self._byte_cursor + utf8_len
                    byte_ends.append(next_byte)
                    if collect_positions:
                        positions.append(CharPosition(ch, self._char_cursor, self._byte_cursor, next_byte))
                    self._char_cursor += 1
                    self._byte_cursor = next_byte
                    cursor += utf8_len
                    continue

            # Byte at cursor cannot begin a valid UTF-8 character.
            # Try deterministic GB18030 2-byte / 4-byte recovery if enabled.
            if self._allow_gb18030 and 0x81 <= b0 <= 0xFE:
                rem = buf_len - cursor
                if rem < 2:
                    if not eof:
                        break
                else:
                    b1 = buf[cursor + 1]
                    if (0x40 <= b1 <= 0x7E) or (0x80 <= b1 <= 0xFE):
                        raw_pair = bytes(buf[cursor : cursor + 2])
                        try:
                            recovered = raw_pair.decode("gb18030")
                        except UnicodeDecodeError:
                            recovered = ""
                        if recovered:
                            next_byte = self._byte_cursor + 2
                            for ch in recovered:
                                chars.append(ch)
                                byte_ends.append(next_byte)
                                if collect_positions:
                                    positions.append(
                                        CharPosition(ch, self._char_cursor, self._byte_cursor, next_byte)
                                    )
                                self._char_cursor += 1
                            recoveries.append(
                                EncodingRecoveryEvent(
                                    action=RecoveryAction.GB18030_RECOVERED,
                                    byte_start=self._byte_cursor,
                                    byte_end=next_byte,
                                    char_index=self._char_cursor - len(recovered),
                                    raw_hex=raw_pair.hex(),
                                    decoded_text=recovered,
                                )
                            )
                            self._byte_cursor = next_byte
                            self._total_recoveries += 1
                            cursor += 2
                            continue
                    elif 0x30 <= b1 <= 0x39:
                        if rem < 4:
                            if not eof:
                                break
                        else:
                            b2 = buf[cursor + 2]
                            b3 = buf[cursor + 3]
                            if 0x81 <= b2 <= 0xFE and 0x30 <= b3 <= 0x39:
                                raw_quad = bytes(buf[cursor : cursor + 4])
                                try:
                                    recovered = raw_quad.decode("gb18030")
                                except UnicodeDecodeError:
                                    recovered = ""
                                if recovered:
                                    next_byte = self._byte_cursor + 4
                                    for ch in recovered:
                                        chars.append(ch)
                                        byte_ends.append(next_byte)
                                        if collect_positions:
                                            positions.append(
                                                CharPosition(ch, self._char_cursor, self._byte_cursor, next_byte)
                                            )
                                        self._char_cursor += 1
                                    recoveries.append(
                                        EncodingRecoveryEvent(
                                            action=RecoveryAction.GB18030_RECOVERED,
                                            byte_start=self._byte_cursor,
                                            byte_end=next_byte,
                                            char_index=self._char_cursor - len(recovered),
                                            raw_hex=raw_quad.hex(),
                                            decoded_text=recovered,
                                        )
                                    )
                                    self._byte_cursor = next_byte
                                    self._total_recoveries += 1
                                    cursor += 4
                                    continue

            # Unrecoverable invalid byte -> emit U+FFFD and advance exactly 1 byte
            bad_byte = bytes(buf[cursor : cursor + 1])
            ch = "\ufffd"
            chars.append(ch)
            next_byte = self._byte_cursor + 1
            byte_ends.append(next_byte)
            if collect_positions:
                positions.append(CharPosition(ch, self._char_cursor, self._byte_cursor, next_byte))
            recoveries.append(
                EncodingRecoveryEvent(
                    action=RecoveryAction.REPLACEMENT_CHAR,
                    byte_start=self._byte_cursor,
                    byte_end=next_byte,
                    char_index=self._char_cursor,
                    raw_hex=bad_byte.hex(),
                    decoded_text=ch,
                )
            )
            self._char_cursor += 1
            self._byte_cursor = next_byte
            self._total_recoveries += 1
            cursor += 1

        if cursor > 0:
            del self._pending[:cursor]

        return StitchedChunk(
            text="".join(chars),
            char_start=start_char,
            char_end=self._char_cursor,
            byte_start=start_byte,
            byte_end=self._byte_cursor,
            positions=tuple(positions),
            byte_ends=tuple(byte_ends),
            recoveries=tuple(recoveries),
        )
