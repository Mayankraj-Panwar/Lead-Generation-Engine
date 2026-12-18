"""Deterministic hashing utilities for raw payloads and substantive content."""

from __future__ import annotations

import hashlib
import json
from typing import Any

HN_SUBSTANTIVE_FIELDS: tuple[str, ...] = (
    "id",
    "type",
    "title",
    "text",
    "url",
    "by",
)


def compute_raw_hash(raw_payload: str) -> str:
    """Return the SHA-256 hex digest of the exact UTF-8 raw payload string."""
    return hashlib.sha256(raw_payload.encode("utf-8")).hexdigest()


def extract_hn_substantive_fields(parsed: dict[str, Any]) -> dict[str, Any]:
    """Extract canonical substantive fields for a Hacker News item.

    Missing keys are explicitly normalized to ``None`` so missing fields and
    explicit ``null`` values hash identically. Engagement-only fields such as
    ``score``, ``descendants``, and ``kids`` are excluded.
    """
    return {field: parsed.get(field, None) for field in HN_SUBSTANTIVE_FIELDS}


def compute_hn_content_hash(parsed: dict[str, Any]) -> str:
    """Return the deterministic SHA-256 hex digest of HN substantive fields."""
    canonical = extract_hn_substantive_fields(parsed)
    serialized = json.dumps(
        canonical,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
