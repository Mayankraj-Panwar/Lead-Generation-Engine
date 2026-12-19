"""Standard source-independent adapter contract and error hierarchy."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal, Protocol, runtime_checkable

import httpx
from pydantic import BaseModel, ConfigDict

CollectionMethod = Literal["api", "feed", "html", "browser"]


class SourceError(Exception):
    """Base error for source registry and adapter operations."""


class UnknownSourceError(SourceError):
    """Raised when a requested source_id is not registered."""


class DisabledSourceError(SourceError):
    """Raised when a registered source is disabled."""


class AdapterConfigError(SourceError):
    """Raised when an adapter or its registration metadata is invalid."""


class DiscoveryError(SourceError):
    """Raised when candidate item ID discovery fails."""


class RetrievalError(SourceError):
    """Raised when retrieving an individual item fails."""


class InvalidSourceResponseError(SourceError):
    """Raised when a source returns malformed JSON or an unexpected shape."""


class NormalizationError(SourceError):
    """Raised when converting a validated source response to IngestedItem fails."""


class SourceMetadata(BaseModel):
    """Static metadata and capabilities describing a registered source."""

    model_config = ConfigDict(frozen=True)

    source_id: str
    name: str
    description: str
    collection_method: CollectionMethod
    enabled: bool = True
    supports_discovery: bool = True
    supports_item_retrieval: bool = True
    base_url: str | None = None
    max_requests_per_second: float | None = None
    permission_notes: str = ""


class IngestedItem(BaseModel):
    """Common source-independent representation for the ingestion pipeline."""

    model_config = ConfigDict(extra="allow")

    source_id: str
    item_id: int
    status: Literal["collected", "deleted", "dead", "temporarily_unavailable"]
    raw_payload: str
    raw_payload_hash: str
    content_hash: str | None = None
    observed_at: datetime
    parsed_payload: dict[str, Any] | None = None


@runtime_checkable
class SourceAdapter(Protocol):
    """Async contract implemented by every lead-discovery source adapter."""

    metadata: SourceMetadata
    terminal_statuses: frozenset[str]

    async def discover_ids(
        self,
        client: httpx.AsyncClient,
        *,
        max_items: int,
    ) -> list[int]:
        """Discover up to ``max_items`` unique candidate source item IDs."""
        ...

    async def fetch_item(
        self,
        client: httpx.AsyncClient,
        item_id: int,
    ) -> IngestedItem:
        """Retrieve, validate, and normalize a single source item."""
        ...
