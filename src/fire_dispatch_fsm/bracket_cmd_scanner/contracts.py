"""Contracts for incremental bracket-tag, quoted-attribute, and embedded-JSON lexical scanning."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class LexTokenKind(str, Enum):
    """Deterministic lexical tokens emitted by the incremental bracket protocol scanner."""

    OPEN_TAG = "open_tag"
    CLOSE_TAG = "close_tag"
    TEXT_SPAN = "text_span"
    PAYLOAD_BODY = "payload_body"
    LEX_FAULT = "lex_fault"


class LexFaultCode(str, Enum):
    """Specific lexical anomaly codes allowing downstream quarantine and stream resync."""

    UNCLOSED_TAG_HEADER = "unclosed_tag_header"
    UNTERMINATED_ATTR_QUOTE = "unterminated_attr_quote"
    MALFORMED_CLOSE_TAG = "malformed_close_tag"
    TAG_HEADER_OVERFLOW = "tag_header_overflow"
    PAYLOAD_OVERFLOW = "payload_overflow"
    TRUNCATED_JSON_STRING = "truncated_json_string"


KNOWN_PROTOCOL_TAGS: frozenset[str] = frozenset(
    {"THINK", "BRIEF", "ASSESS", "DISPATCH", "REINFORCE", "EVACUATE"}
)
ACTION_PROTOCOL_TAGS: frozenset[str] = frozenset({"DISPATCH", "REINFORCE", "EVACUATE"})
INFO_PROTOCOL_TAGS: frozenset[str] = frozenset({"THINK", "BRIEF", "ASSESS"})


@dataclass(frozen=True)
class BracketLexToken:
    """Single lexical token with exact original character offsets and parsed metadata."""

    kind: LexTokenKind
    char_start: int
    char_end: int
    tag_name: str = ""
    attributes: tuple[tuple[str, str], ...] = field(default_factory=tuple)
    text: str = ""
    fault_code: LexFaultCode | None = None
    json_max_depth: int = 0

    @property
    def attr_dict(self) -> dict[str, str]:
        return dict(self.attributes)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "tag_name": self.tag_name,
            "attributes": dict(self.attributes),
            "text": self.text,
            "char_start": self.char_start,
            "char_end": self.char_end,
            "fault_code": self.fault_code.value if self.fault_code else None,
            "json_max_depth": self.json_max_depth,
        }


@dataclass(frozen=True)
class ScannerLimits:
    """Bounded lexical scanner limits guarding against hostile or runaway inputs."""

    max_tag_header_chars: int = 1024
    max_payload_chars: int = 32768
    text_emit_stride: int = 64
    clause_delimiters: str = "。！？；\n"
