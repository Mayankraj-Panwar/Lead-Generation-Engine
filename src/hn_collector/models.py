"""Pydantic models for Hacker News items and collection summaries."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, StrictInt


class HNItem(BaseModel):
    """Validated representation of a Hacker News API item.

    All fields except ``id`` are optional because Hacker News items vary by
    type and availability. Extra fields returned by the API are preserved.
    """

    model_config = ConfigDict(extra="allow")

    id: StrictInt
    type: str | None = None
    by: str | None = None
    time: int | None = None
    title: str | None = None
    text: str | None = None
    url: str | None = None
    score: int | None = None
    descendants: int | None = None
    kids: list[int] | None = None
    deleted: bool | None = None
    dead: bool | None = None
    parent: int | None = None
    parts: list[int] | None = None
    poll: int | None = None

    @property
    def is_unavailable(self) -> bool:
        """Return True if the item is marked deleted or dead."""
        return bool(self.deleted or self.dead)


class CollectionSummary(BaseModel):
    """Summary metrics for a single collector run."""

    ids_discovered: int = 0
    items_attempted: int = 0
    items_stored: int = 0
    existing_skipped: int = 0
    unavailable_items: int = 0
    validation_failures: int = 0
    request_failures: int = 0

    def to_dict(self) -> dict[str, Any]:
        """Return summary as a plain dictionary."""
        return self.model_dump()
