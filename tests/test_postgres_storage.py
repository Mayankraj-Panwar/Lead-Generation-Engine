"""PostgreSQL persistence, configuration, and error-handling tests."""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

import httpx
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from hn_collector import cli
from hn_collector.collector import DEFAULT_BASE_URL, HNCollector
from hn_collector.db import Base, DatabaseConfigError, RawItemRecord, create_db_engine, get_database_url
from hn_collector.storage import DatabaseUnavailableError, PostgresStorage


def test_missing_database_url_raises_clear_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with pytest.raises(DatabaseConfigError, match="DATABASE_URL is not set"):
        get_database_url()


def test_unreachable_postgres_raises_database_unavailable() -> None:
    storage = PostgresStorage("postgresql+psycopg://postgres:bad@127.0.0.1:59999/nonexistent")
    try:
        with pytest.raises(DatabaseUnavailableError, match="Unable to connect to PostgreSQL"):
            storage.verify_connection()
    finally:
        storage.close()


def test_cli_returns_1_when_database_url_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert cli.main(["--max-stories", "1"]) == 1


TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")


@pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; skipping live PostgreSQL integration tests.",
)
class TestPostgresIntegration:
    @pytest.fixture
    def pg_storage(self):
        engine = create_db_engine(TEST_DATABASE_URL)
        Base.metadata.drop_all(engine)
        Base.metadata.create_all(engine)
        try:
            with PostgresStorage(engine=engine) as storage:
                storage.verify_connection()
                yield storage
        finally:
            Base.metadata.drop_all(engine)
            engine.dispose()

    def test_insert_retrieve_and_timezone_aware_timestamp(self, pg_storage: PostgresStorage) -> None:
        raw = '{"id": 42, "title": "Ask HN: Postgres"}'
        assert pg_storage.save_item("hacker_news_ask", 42, raw, "collected") is True
        row = pg_storage.get_item("hacker_news_ask", 42)
        assert row is not None
        assert row["raw_payload"] == raw
        assert row["status"] == "collected"
        assert isinstance(row["fetched_at"], datetime)
        assert row["fetched_at"].tzinfo is not None

    def test_duplicate_and_permanent_immutability(self, pg_storage: PostgresStorage) -> None:
        from datetime import timedelta

        t0 = datetime(2026, 12, 19, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(seconds=1)
        t2 = t0 + timedelta(seconds=2)
        t3 = t0 + timedelta(seconds=3)

        assert pg_storage.save_item("hacker_news_ask", 10, '{"id":10}', "collected", fetched_at=t0) is True
        # Identical content reuses the existing snapshot without overwriting
        assert pg_storage.save_item("hacker_news_ask", 10, '{"id":10}', "collected", fetched_at=t1) is True
        assert pg_storage.count_snapshots("hacker_news_ask", 10) == 1
        assert pg_storage.get_item("hacker_news_ask", 10)["raw_payload"] == '{"id":10}'

        assert pg_storage.save_item("hacker_news_ask", 11, "null", "temporarily_unavailable", fetched_at=t2) is True
        assert pg_storage.save_item("hacker_news_ask", 11, '{"id":11}', "collected", fetched_at=t3) is True
        assert pg_storage.get_item("hacker_news_ask", 11)["status"] == "collected"

    def test_transaction_rollback_on_failure(self, pg_storage: PostgresStorage) -> None:
        with pytest.raises(IntegrityError):
            with pg_storage._session_factory() as session, session.begin():
                session.add(
                    RawItemRecord(
                        source="hacker_news_ask",
                        item_id=99,
                        raw_payload="{}",
                        fetched_at=datetime.now(timezone.utc),
                        status="collected",
                    )
                )
                session.add(
                    RawItemRecord(
                        source="hacker_news_ask",
                        item_id=99,
                        raw_payload="{}",
                        fetched_at=datetime.now(timezone.utc),
                        status="collected",
                    )
                )
        assert pg_storage.count_items("hacker_news_ask") == 0

    def test_collector_end_to_end_with_postgres(self, pg_storage: PostgresStorage) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[5001])
            if request.url.path == "/v0/item/5001.json":
                return httpx.Response(200, json={"id": 5001, "title": "PG Story"})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=1, client=client)
                summary = await collector.collect()
                assert summary.items_stored == 1
                assert pg_storage.get_item(collector.source, 5001)["status"] == "collected"

        asyncio.run(run())
