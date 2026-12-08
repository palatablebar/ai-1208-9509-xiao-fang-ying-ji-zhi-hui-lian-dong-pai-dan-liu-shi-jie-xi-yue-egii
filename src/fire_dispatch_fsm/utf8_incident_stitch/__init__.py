"""Public API for incremental UTF-8/GB18030 byte stitching and offset alignment."""

from .contracts import (
    CharPosition,
    EncodingRecoveryEvent,
    NormalizedSpanAlignment,
    RecoveryAction,
    StitchedChunk,
)
from .service import Utf8IncidentStitcher, normalize_with_offset_map

__all__ = [
    "CharPosition",
    "EncodingRecoveryEvent",
    "NormalizedSpanAlignment",
    "RecoveryAction",
    "StitchedChunk",
    "Utf8IncidentStitcher",
    "normalize_with_offset_map",
]
