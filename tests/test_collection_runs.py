"""PostgreSQL integration tests for collection_runs tracking and lifecycle."""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

import httpx
import pytest
from sqlalchemy import select

from hn_collector.collector import DEFAULT_BASE_URL, HNCollector
from hn_collector.db import (
    Base,
    CollectionRunRecord,
    SourceObservationRecord,
    create_db_engine,
)
from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash
from hn_collector.storage import PostgresStorage

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")


@pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; skipping live PostgreSQL run-tracking tests.",
)
class TestCollectionRuns:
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

    def test_successful_run_and_observation_association(
        self, pg_storage: PostgresStorage
    ) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[101, 102])
            if request.url.path == "/v0/item/101.json":
                return httpx.Response(200, json={"id": 101, "title": "One"})
            if request.url.path == "/v0/item/102.json":
                return httpx.Response(200, json={"id": 102, "title": "Two"})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=2, client=client)
                summary = await collector.collect()
                assert summary.items_stored == 2

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            runs = session.scalars(select(CollectionRunRecord)).all()
            assert len(runs) == 1
            r = runs[0]
            assert r.status == "completed"
            assert r.completed_at is not None
            assert r.discovered_count == 2
            assert r.attempted_count == 2
            assert r.fetched_count == 2
            assert r.new_snapshots_count == 2
            assert r.unchanged_count == 0
            assert r.skipped_count == 0
            assert r.failed_count == 0
            assert r.error_summary is None

            obs_list = session.scalars(select(SourceObservationRecord)).all()
            assert len(obs_list) == 2
            assert all(o.run_id == r.id for o in obs_list)

    def test_partial_item_failures_and_classification(
        self, pg_storage: PostgresStorage
    ) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[201, 202, 203])
            if request.url.path == "/v0/item/201.json":
                return httpx.Response(200, json={"id": 201, "title": "Good"})
            if request.url.path == "/v0/item/202.json":
                return httpx.Response(404)
            if request.url.path == "/v0/item/203.json":
                return httpx.Response(200, json={"id": "bad"})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=3, client=client)
                await collector.collect()

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "completed_with_errors"
            assert r.discovered_count == 3
            assert r.attempted_count == 3
            assert r.fetched_count == 1
            assert r.new_snapshots_count == 1
            assert r.failed_count == 2
            assert r.error_summary is not None
            assert "http_api=1" in r.error_summary
            assert "validation=1" in r.error_summary

    def test_complete_discovery_failure_marks_run_failed(
        self, pg_storage: PostgresStorage
    ) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ReadTimeout("Timeout", request=request)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(
                    pg_storage,
                    max_stories=2,
                    max_retries=0,
                    client=client,
                )
                summary = await collector.collect()
                assert summary.request_failures == 1

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "failed"
            assert r.completed_at is not None
            assert r.failed_count == 1
            assert r.error_summary == "network_timeout=1"

    def test_unexpected_exception_finalizes_run_as_failed(
        self, pg_storage: PostgresStorage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def boom(*_args, **_kwargs):
            raise RuntimeError("Simulated crash")

        async def run() -> None:
            collector = HNCollector(pg_storage, max_stories=1)
            monkeypatch.setattr(collector, "discover_story_ids", boom)
            with pytest.raises(RuntimeError, match="Simulated crash"):
                await collector.collect()

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "failed"
            assert r.completed_at is not None
            assert r.error_summary == "unexpected: RuntimeError"

    def test_finalize_run_is_idempotent_and_historical_obs_without_run_id(
        self, pg_storage: PostgresStorage
    ) -> None:
        run_id = pg_storage.create_run("hn")
        assert pg_storage.finalize_run(run_id, status="completed") is True
        assert pg_storage.finalize_run(run_id, status="failed") is False
        assert pg_storage.get_run(run_id)["status"] == "completed"

        # Historical observation without run_id
        res = pg_storage.record_observation(
            source="hn",
            item_id=999,
            raw_payload='{"id":999}',
            raw_payload_hash=compute_raw_hash('{"id":999}'),
            content_hash=compute_hn_content_hash({"id": 999}),
            status="collected",
            observed_at=datetime.now(timezone.utc),
            run_id=None,
        )
        assert res.created_snapshot is True
