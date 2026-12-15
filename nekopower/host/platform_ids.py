"""Opaque platform message IDs are not actor IDs or filesystem path segments."""
from typing import Any


MAX_EXTERNAL_MESSAGE_ID_CHARS = 1024


def normalize_external_message_id(value: Any) -> str:
    """Preserve the exact provider token for deduplication and passive replies.

    Message IDs can contain encoded punctuation or exceed actor-ID limits. They
    are stored as bound SQL values and sent as JSON, never used as paths. Reject
    empty/oversized IDs, whitespace and control characters without stripping or
    rewriting valid tokens, which would break reply anchors and deduplication.
    """
    if not isinstance(value, str) or not 1 <= len(value) <= MAX_EXTERNAL_MESSAGE_ID_CHARS:
        return ""
    if not value.isprintable() or any(char.isspace() for char in value):
        return ""
    return value
