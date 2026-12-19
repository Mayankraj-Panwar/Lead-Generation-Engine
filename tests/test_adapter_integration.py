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

    def __init__(self, source_id: str = "fake_feed", enabled: bool = True) -> None:
        self.metadata = SourceMetadata(
            source_id=source_id,
            name="Fake Feed",
            description="Fake adapter used to test generic orchestration.",
            collection_method="feed",
            enabled=enabled,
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
