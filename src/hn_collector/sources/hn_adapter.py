"""Hacker News Ask HN adapter implementing the SourceAdapter contract."""

from __future__ import annotations

import json
from datetime import datetime, timezone

import httpx
from pydantic import ValidationError

from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash
from hn_collector.models import HNItem
from hn_collector.sources.base import (
    DiscoveryError,
    IngestedItem,
    InvalidSourceResponseError,
    NormalizationError,
    RetrievalError,
    SourceMetadata,
)

DEFAULT_HN_SOURCE_ID = "hacker_news_ask"
DEFAULT_HN_METADATA = SourceMetadata(
    source_id=DEFAULT_HN_SOURCE_ID,
    name="Hacker News Ask HN",
    description="Official Hacker News Firebase API Ask HN stories.",
    collection_method="api",
    enabled=True,
    supports_discovery=True,
    supports_item_retrieval=True,
    base_url="https://hacker-news.firebaseio.com/v0/",
    max_requests_per_second=None,
    permission_notes=(
        "Uses the official read-only Hacker News Firebase API "
        "(https://hacker-news.firebaseio.com/v0/)."
    ),
)


class HackerNewsAskAdapter:
    """SourceAdapter implementation for Hacker News Ask HN stories."""

    terminal_statuses: frozenset[str] = frozenset({"deleted", "dead"})

    def __init__(self, metadata: SourceMetadata | None = None) -> None:
        self.metadata = metadata or DEFAULT_HN_METADATA

    async def discover_ids(
        self,
        client: httpx.AsyncClient,
        *,
        max_items: int,
    ) -> list[int]:
        """Discover up to ``max_items`` unique Ask HN story IDs."""
        if max_items < 0:
            raise ValueError("max_items must be >= 0")
        try:
            response = await client.get("askstories.json")
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise DiscoveryError(f"Ask HN discovery failed: {exc}") from exc

        try:
            parsed = response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise InvalidSourceResponseError(f"Invalid JSON in askstories.json: {exc}") from exc

        if not isinstance(parsed, list):
            raise InvalidSourceResponseError(
                f"Expected list of story IDs, got {type(parsed).__name__}"
            )
        story_ids = [
            item for item in parsed if isinstance(item, int) and not isinstance(item, bool)
        ]
        if len(story_ids) != len(parsed):
            raise InvalidSourceResponseError("Story ID list contained non-integer values")
        return list(dict.fromkeys(story_ids))[:max_items]

    async def fetch_item(
        self,
        client: httpx.AsyncClient,
        item_id: int,
    ) -> IngestedItem:
        """Retrieve, validate, and normalize a single Hacker News item."""
        try:
            response = await client.get(f"item/{item_id}.json")
            response.raise_for_status()
        except httpx.HTTPError as exc:
            raise RetrievalError(f"Failed to retrieve HN item {item_id}: {exc}") from exc

        raw_text = response.text
        try:
            parsed = response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise InvalidSourceResponseError(
                f"Invalid JSON for HN item {item_id}: {exc}"
            ) from exc

        observed_at = datetime.now(timezone.utc)
        raw_hash = compute_raw_hash(raw_text)

        if parsed is None:
            return IngestedItem(
                source_id=self.metadata.source_id,
                item_id=item_id,
                status="temporarily_unavailable",
                raw_payload=raw_text,
                raw_payload_hash=raw_hash,
                content_hash=None,
                observed_at=observed_at,
                parsed_payload=None,
            )

        if not isinstance(parsed, dict):
            raise InvalidSourceResponseError(
                f"Expected JSON object for HN item {item_id}, got {type(parsed).__name__}"
            )

        try:
            item = HNItem.model_validate(parsed)
        except ValidationError as exc:
            raise NormalizationError(f"Validation failed for HN item {item_id}: {exc}") from exc

        if item.id != item_id:
            raise NormalizationError(
                f"Mismatched HN item ID: requested {item_id}, got {item.id}"
            )

        if item.is_unavailable:
            status = "deleted" if item.deleted else "dead"
            return IngestedItem(
                source_id=self.metadata.source_id,
                item_id=item_id,
                status=status,
                raw_payload=raw_text,
                raw_payload_hash=raw_hash,
                content_hash=None,
                observed_at=observed_at,
                parsed_payload=parsed,
            )

        return IngestedItem(
            source_id=self.metadata.source_id,
            item_id=item_id,
            status="collected",
            raw_payload=raw_text,
            raw_payload_hash=raw_hash,
            content_hash=compute_hn_content_hash(parsed),
            observed_at=observed_at,
            parsed_payload=parsed,
        )
