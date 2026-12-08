"""Contracts for incremental UTF-8/GB18030 byte stitching and character-offset alignment."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class RecoveryAction(str, Enum):
    """Disposition taken when malformed non-UTF-8 bytes appear in a dispatch stream."""

    BOM_STRIPPED = "bom_stripped"
    GB18030_RECOVERED = "gb18030_recovered"
    REPLACEMENT_CHAR = "replacement_char"
    TRUNCATED_EOF_BYTES = "truncated_eof_bytes"


@dataclass(frozen=True, slots=True)
class CharPosition:
    """Exact mapping of a single decoded Unicode scalar to original byte and char indices."""

    char: str
    char_index: int
    byte_start: int
    byte_end: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "char": self.char,
            "char_index": self.char_index,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
        }


@dataclass(frozen=True)
class EncodingRecoveryEvent:
    """Diagnostic record emitted whenever BOM stripping or encoding recovery occurs."""

    action: RecoveryAction
    byte_start: int
    byte_end: int
    char_index: int
    raw_hex: str
    decoded_text: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action.value,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "char_index": self.char_index,
            "raw_hex": self.raw_hex,
            "decoded_text": self.decoded_text,
        }


@dataclass(frozen=True)
class StitchedChunk:
    """Incremental decoded output of feeding a raw byte slice into the UTF-8 stitcher."""

    text: str
    char_start: int
    char_end: int
    byte_start: int
    byte_end: int
    positions: tuple[CharPosition, ...] = field(default_factory=tuple)
    byte_ends: tuple[int, ...] = field(default_factory=tuple)
    recoveries: tuple[EncodingRecoveryEvent, ...] = field(default_factory=tuple)

    @property
    def is_empty(self) -> bool:
        return len(self.text) == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "text": self.text,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "byte_start": self.byte_start,
            "byte_end": self.byte_end,
            "recovery_count": len(self.recoveries),
        }


@dataclass(frozen=True)
class NormalizedSpanAlignment:
    """NFKC-normalized text alongside exact per-character slices back to the source string."""

    raw_text: str
    normalized_text: str
    orig_spans: tuple[tuple[int, int], ...]

    def map_normalized_span(self, norm_start: int, norm_end: int) -> tuple[int, int]:
        """Project a slice [norm_start, norm_end) on normalized_text back to raw_text indices."""
        if not self.orig_spans or norm_start >= norm_end:
            return (0, 0)
        clamped_start = max(0, min(norm_start, len(self.orig_spans) - 1))
        clamped_end = max(clamped_start + 1, min(norm_end, len(self.orig_spans)))
        raw_start = self.orig_spans[clamped_start][0]
        raw_end = self.orig_spans[clamped_end - 1][1]
        return (raw_start, raw_end)

    def slice_raw(self, norm_start: int, norm_end: int) -> str:
        raw_start, raw_end = self.map_normalized_span(norm_start, norm_end)
        return self.raw_text[raw_start:raw_end]
