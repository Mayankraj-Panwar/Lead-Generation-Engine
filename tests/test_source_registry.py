"""Tests for SourceAdapter contract, SourceRegistry, and HackerNewsAskAdapter."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import httpx
import pytest

from hn_collector.collector import DEFAULT_BASE_URL
from hn_collector.sources import (
    AdapterConfigError,
    DisabledSourceError,
    DiscoveryError,
    HackerNewsAskAdapter,
    IngestedItem,
    InvalidSourceResponseError,
    NormalizationError,
    SourceAdapter,
    SourceMetadata,
    SourceRegistry,
    UnknownSourceError,
)


class _FakeAdapter:
    terminal_statuses = frozenset({"deleted"})

    def __init__(self, source_id: str = "fake_source", enabled: bool = True) -> None:
        self.metadata = SourceMetadata(
            source_id=source_id,
            name="Fake Source",
            description="Offline fake adapter for tests.",
            collection_method="api",
            enabled=enabled,
        )

    async def discover_ids(self, client: httpx.AsyncClient, *, max_items: int) -> list[int]:
        return [1, 2][:max_items]

    async def fetch_item(self, client: httpx.AsyncClient, item_id: int) -> IngestedItem:
        return IngestedItem(
            source_id=self.metadata.source_id,
            item_id=item_id,
            status="collected",
            raw_payload=f'{{"id":{item_id}}}',
            raw_payload_hash="a" * 64,
            content_hash="b" * 64,
            observed_at=datetime.now(timezone.utc),
        )


def test_registry_register_lookup_list_and_errors() -> None:
    registry = SourceRegistry()
    enabled_adapter = _FakeAdapter("fake_enabled", enabled=True)
    disabled_adapter = _FakeAdapter("fake_disabled", enabled=False)

    assert isinstance(enabled_adapter, SourceAdapter)
    registry.register(enabled_adapter)
    registry.register(disabled_adapter)

    # Duplicate registration rejected
    with pytest.raises(AdapterConfigError, match="already registered"):
        registry.register(_FakeAdapter("fake_enabled"))

    # Invalid adapter rejected
    with pytest.raises(AdapterConfigError, match="does not implement"):
        registry.register(object())  # type: ignore[arg-type]

    # Empty source_id rejected
    with pytest.raises(AdapterConfigError, match="non-empty"):
        registry.register(_FakeAdapter("   "))

    # Unknown source rejected
    with pytest.raises(UnknownSourceError):
        registry.get("nonexistent")

    # Disabled source rejected when require_enabled=True
    with pytest.raises(DisabledSourceError):
        registry.get("fake_disabled")
    assert registry.get("fake_disabled", require_enabled=False) is disabled_adapter

    assert registry.is_enabled("fake_enabled") is True
    assert registry.is_enabled("fake_disabled") is False
    assert len(registry.list_sources()) == 2
    assert [m.source_id for m in registry.list_sources(enabled_only=True)] == ["fake_enabled"]


def test_hn_adapter_discovery_retrieval_and_errors() -> None:
    adapter = HackerNewsAskAdapter()
    assert isinstance(adapter, SourceAdapter)

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[10, 10, 20, 30])
        if request.url.path == "/v0/item/10.json":
            return httpx.Response(
                200,
                json={"id": 10, "type": "story", "title": "Ask HN: Test", "custom_extra": "kept"},
            )
        if request.url.path == "/v0/item/20.json":
            return httpx.Response(200, content=b"null")
        if request.url.path == "/v0/item/30.json":
            return httpx.Response(200, json={"id": 999, "title": "Wrong ID"})
        if request.url.path == "/v0/item/40.json":
            return httpx.Response(200, json=["not-a-dict"])
        return httpx.Response(500)

    async def run() -> None:
        async with httpx.AsyncClient(
            base_url=DEFAULT_BASE_URL,
            transport=httpx.MockTransport(handler),
        ) as client:
            ids = await adapter.discover_ids(client, max_items=2)
            assert ids == [10, 20]

            item_10 = await adapter.fetch_item(client, 10)
            assert item_10.status == "collected"
            assert item_10.source_id == "hacker_news_ask"
            assert item_10.parsed_payload["custom_extra"] == "kept"
            assert item_10.content_hash is not None

            item_20 = await adapter.fetch_item(client, 20)
            assert item_20.status == "temporarily_unavailable"
            assert item_20.content_hash is None

            with pytest.raises(NormalizationError, match="Mismatched"):
                await adapter.fetch_item(client, 30)

            with pytest.raises(InvalidSourceResponseError, match="Expected JSON object"):
                await adapter.fetch_item(client, 40)

    asyncio.run(run())


def test_hn_adapter_discovery_failure_raises_discovery_error() -> None:
    adapter = HackerNewsAskAdapter()

    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    async def run() -> None:
        async with httpx.AsyncClient(
            base_url=DEFAULT_BASE_URL,
            transport=httpx.MockTransport(handler),
        ) as client:
            with pytest.raises(DiscoveryError):
                await adapter.discover_ids(client, max_items=5)

    asyncio.run(run())
