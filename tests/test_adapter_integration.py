"""Integration tests verifying HNCollector delegates through SourceAdapter and SourceRegistry."""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

import httpx
import pytest

from hn_collector.collector import DEFAULT_BASE_URL, HNCollector
from hn_collector.db import Base, create_db_engine
from hn_collector.hashing import compute_raw_hash
from hn_collector.sources import (
    AdapterConfigError,
    DisabledSourceError,
    HackerNewsAskAdapter,
    IngestedItem,
    SourceMetadata,
    SourceRegistry,
    UnknownSourceError,
)
from hn_collector.storage import PostgresStorage

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")


class _FakeEndToEndAdapter:
    terminal_statuses = frozenset({"deleted"})

    def __init__(
        self,
        source_id: str = "fake_feed",
        enabled: bool = True,
        base_url: str | None = "https://fake.example.com/v1/",
    ) -> None:
        self.metadata = SourceMetadata(
            source_id=source_id,
            name="Fake Feed",
            description="Fake adapter used to test generic orchestration.",
            collection_method="feed",
            enabled=enabled,
            base_url=base_url,
        )
        self.discovered = False
        self.fetched_ids: list[int] = []

    async def discover_ids(self, client: httpx.AsyncClient, *, max_items: int) -> list[int]:
        self.discovered = True
        return [11, 22][:max_items]

    async def fetch_item(self, client: httpx.AsyncClient, item_id: int) -> IngestedItem:
        self.fetched_ids.append(item_id)
        raw = f'{{"id":{item_id},"title":"Fake {item_id}"}}'
        return IngestedItem(
            source_id=self.metadata.source_id,
            item_id=item_id,
            status="collected",
            raw_payload=raw,
            raw_payload_hash=compute_raw_hash(raw),
            content_hash=compute_raw_hash(f"fake:{item_id}"),
            observed_at=datetime.now(timezone.utc),
            parsed_payload={"id": item_id, "title": f"Fake {item_id}"},
        )


def test_collector_rejects_unknown_and_disabled_sources_from_registry() -> None:
    registry = SourceRegistry()
    registry.register(_FakeEndToEndAdapter("disabled_src", enabled=False))

    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            with pytest.raises(UnknownSourceError):
                HNCollector(storage, source="missing_src", registry=registry)
            with pytest.raises(DisabledSourceError):
                HNCollector(storage, source="disabled_src", registry=registry)
    finally:
        engine.dispose()


def test_collector_defaults_to_hn_adapter() -> None:
    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            collector = HNCollector(storage)
            assert isinstance(collector.adapter, HackerNewsAskAdapter)
    finally:
        engine.dispose()


@pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; skipping live PostgreSQL adapter integration test.",
)
def test_fake_adapter_runs_end_to_end_against_postgres() -> None:
    engine = create_db_engine(TEST_DATABASE_URL)
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    adapter = _FakeEndToEndAdapter("fake_feed", enabled=True)
    registry = SourceRegistry()
    registry.register(adapter)

    try:
        with PostgresStorage(engine=engine) as storage:
            async def run() -> None:
                async with httpx.AsyncClient(base_url=DEFAULT_BASE_URL) as client:
                    collector = HNCollector(
                        storage,
                        source="fake_feed",
                        registry=registry,
                        max_stories=5,
                        client=client,
                    )
                    summary = await collector.collect()
                    assert adapter.discovered is True
                    assert sorted(adapter.fetched_ids) == [11, 22]
                    assert summary.ids_discovered == 2
                    assert summary.items_stored == 2
                    assert storage.count_items("fake_feed") == 2
                    assert storage.count_snapshots("fake_feed", 11) == 1
                    assert storage.count_snapshots("fake_feed", 22) == 1

            asyncio.run(run())
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


def test_direct_adapter_injection_validation() -> None:
    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            # Non-conforming adapter
            with pytest.raises(AdapterConfigError, match="does not implement"):
                HNCollector(storage, adapter=object())  # type: ignore[arg-type]

            # Disabled injected adapter
            with pytest.raises(DisabledSourceError, match="is disabled"):
                HNCollector(
                    storage,
                    source="disabled_src",
                    adapter=_FakeEndToEndAdapter("disabled_src", enabled=False),
                )

            # Mismatched source_id on injected adapter
            with pytest.raises(AdapterConfigError, match="does not match"):
                HNCollector(
                    storage,
                    source="expected_src",
                    adapter=_FakeEndToEndAdapter("other_src", enabled=True),
                )
    finally:
        engine.dispose()


def test_ingestion_rejects_mismatched_source_id_and_raw_hash() -> None:
    class _BadIdentityAdapter(_FakeEndToEndAdapter):
        async def discover_ids(self, client: httpx.AsyncClient, *, max_items: int) -> list[int]:
            return [101, 102]

        async def fetch_item(self, client: httpx.AsyncClient, item_id: int) -> IngestedItem:
            raw = f'{{"id":{item_id}}}'
            if item_id == 101:
                return IngestedItem(
                    source_id="wrong_source",
                    item_id=item_id,
                    status="collected",
                    raw_payload=raw,
                    raw_payload_hash=compute_raw_hash(raw),
                    content_hash=compute_raw_hash("c"),
                    observed_at=datetime.now(timezone.utc),
                )
            return IngestedItem(
                source_id=self.metadata.source_id,
                item_id=item_id,
                status="collected",
                raw_payload=raw,
                raw_payload_hash="0" * 64,  # wrong hash
                content_hash=compute_raw_hash("c"),
                observed_at=datetime.now(timezone.utc),
            )

    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            async def run() -> None:
                collector = HNCollector(
                    storage,
                    source="bad_src",
                    adapter=_BadIdentityAdapter("bad_src"),
                )
                summary = await collector.collect()
                assert summary.validation_failures == 2
                assert summary.items_stored == 0
                assert storage.count_items("bad_src") == 0

            asyncio.run(run())
    finally:
        engine.dispose()


def test_retrying_proxy_forwards_params_headers_and_absolute_url() -> None:
    captured: list[httpx.Request] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, json={"ok": True})

    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            async def run() -> None:
                async with httpx.AsyncClient(
                    base_url=DEFAULT_BASE_URL,
                    transport=httpx.MockTransport(handler),
                ) as client:
                    collector = HNCollector(storage, client=client)
                    resp = await collector._request_response(
                        client,
                        "https://example.org/api/items",
                        params={"page": "2"},
                        headers={"X-Custom": "abc"},
                    )
                    assert resp.status_code == 200
                    assert len(captured) == 1
                    assert str(captured[0].url) == "https://example.org/api/items?page=2"
                    assert captured[0].headers["x-custom"] == "abc"

            asyncio.run(run())
    finally:
        engine.dispose()


def test_source_metadata_base_url_and_override_precedence() -> None:
    adapter = _FakeEndToEndAdapter("custom_src")
    adapter.metadata = SourceMetadata(
        source_id="custom_src",
        name="Custom Source",
        description="Custom base URL test adapter.",
        collection_method="api",
        enabled=True,
        base_url="https://api.example.com/v1",
    )

    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            c_default = HNCollector(storage, source="custom_src", adapter=adapter)
            assert c_default.base_url == "https://api.example.com/v1/"

            c_override = HNCollector(
                storage,
                source="custom_src",
                adapter=adapter,
                base_url="https://override.example.com/v2",
            )
            assert c_override.base_url == "https://override.example.com/v2/"

            with pytest.raises(ValueError, match="Invalid base_url"):
                HNCollector(
                    storage,
                    source="custom_src",
                    adapter=adapter,
                    base_url="not-a-valid-url",
                )
    finally:
        engine.dispose()


def test_source_metadata_rate_limit_precedence_and_validation() -> None:
    slow = _FakeEndToEndAdapter("slow_src")
    slow.metadata = SourceMetadata(
        source_id="slow_src",
        name="Slow Source",
        description="1 req/s adapter.",
        collection_method="api",
        enabled=True,
        base_url="https://slow.example.com/v1/",
        max_requests_per_second=1.0,
    )
    fast = _FakeEndToEndAdapter("fast_src")
    fast.metadata = SourceMetadata(
        source_id="fast_src",
        name="Fast Source",
        description="10 req/s adapter.",
        collection_method="api",
        enabled=True,
        base_url="https://fast.example.com/v1/",
        max_requests_per_second=10.0,
    )
    bad = _FakeEndToEndAdapter("bad_rps_src")
    bad.metadata = SourceMetadata(
        source_id="bad_rps_src",
        name="Bad RPS",
        description="Invalid rate limit.",
        collection_method="api",
        enabled=True,
        base_url="https://bad.example.com/v1/",
        max_requests_per_second=0.0,
    )
    no_url = _FakeEndToEndAdapter("no_url_src", base_url=None)

    engine = create_db_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            c_slow = HNCollector(storage, source="slow_src", adapter=slow)
            c_fast = HNCollector(storage, source="fast_src", adapter=fast)
            c_override = HNCollector(
                storage,
                source="slow_src",
                adapter=slow,
                max_requests_per_second=5.0,
            )
            assert c_slow.max_requests_per_second == 1.0
            assert c_fast.max_requests_per_second == 10.0
            assert c_override.max_requests_per_second == 5.0

            with pytest.raises(ValueError, match="finite and > 0"):
                HNCollector(storage, source="bad_rps_src", adapter=bad)

            with pytest.raises(AdapterConfigError, match="no configured base_url"):
                HNCollector(storage, source="no_url_src", adapter=no_url)
    finally:
        engine.dispose()
