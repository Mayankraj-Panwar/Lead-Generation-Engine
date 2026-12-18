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
            assert r.failed_count == 1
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

    def test_cancellation_during_discovery(
        self, pg_storage: PostgresStorage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def cancel_discovery(*_args, **_kwargs):
            raise asyncio.CancelledError()

        async def run() -> None:
            collector = HNCollector(pg_storage, max_stories=1)
            monkeypatch.setattr(collector, "discover_story_ids", cancel_discovery)
            with pytest.raises(asyncio.CancelledError):
                await collector.collect()

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "failed"
            assert r.completed_at is not None
            assert r.failed_count == 1
            assert r.error_summary == "cancelled: CancelledError"

    def test_cancellation_during_item_processing(
        self, pg_storage: PostgresStorage
    ) -> None:
        started = asyncio.Event()

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[301])
            if request.url.path == "/v0/item/301.json":
                started.set()
                await asyncio.sleep(5)
                return httpx.Response(200, json={"id": 301})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=1, client=client)
                task = asyncio.create_task(collector.collect())
                await started.wait()
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "failed"
            assert r.completed_at is not None
            assert r.failed_count == 1
            assert r.error_summary == "cancelled: CancelledError"

    def test_unexpected_child_exception_cancels_active_sibling_before_finalization(
        self, pg_storage: PostgresStorage
    ) -> None:
        second_started = asyncio.Event()
        second_cancelled = False

        async def handler(request: httpx.Request) -> httpx.Response:
            nonlocal second_cancelled
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[401, 402])
            if request.url.path == "/v0/item/401.json":
                await second_started.wait()
                raise RuntimeError("Unexpected child boom")
            if request.url.path == "/v0/item/402.json":
                second_started.set()
                try:
                    await asyncio.sleep(5)
                except asyncio.CancelledError:
                    second_cancelled = True
                    raise
                return httpx.Response(200, json={"id": 402})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(
                    pg_storage, max_stories=2, max_concurrency=2, client=client
                )
                with pytest.raises(RuntimeError, match="Unexpected child boom"):
                    await collector.collect()

        asyncio.run(run())
        assert second_cancelled is True
        assert pg_storage.count_observations( "hacker_news_ask", 402) == 0

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "failed"
            assert r.failed_count == 1
            assert r.error_summary == "unexpected: RuntimeError"

    def test_database_failure_classification_and_duplicate_discovered_ids(
        self, pg_storage: PostgresStorage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from hn_collector.storage import StorageError

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[501, 501, 502])
            if request.url.path == "/v0/item/501.json":
                return httpx.Response(200, json={"id": 501, "title": "OK"})
            if request.url.path == "/v0/item/502.json":
                return httpx.Response(200, json={"id": 502, "title": "DB Fail"})
            return httpx.Response(404)

        orig_record = pg_storage.record_observation

        def flaky_record(**kwargs):
            if kwargs["item_id"] == 502:
                raise StorageError("Simulated DB failure")
            return orig_record(**kwargs)

        monkeypatch.setattr(pg_storage, "record_observation", flaky_record)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=5, client=client)
                summary = await collector.collect()
                assert summary.ids_discovered == 2
                assert summary.items_attempted == 2
                assert summary.items_stored == 1
                assert summary.request_failures == 1

        asyncio.run(run())

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "completed_with_errors"
            assert r.discovered_count == 2
            assert r.attempted_count == 2
            assert r.failed_count == 1
            assert r.error_summary == "database=1"

    def test_finalize_run_input_validation(self, pg_storage: PostgresStorage) -> None:
        run_id = pg_storage.create_run("hn")
        with pytest.raises(ValueError, match="Invalid terminal run status"):
            pg_storage.finalize_run(run_id, status="running")
        with pytest.raises(ValueError, match="must be >= 0"):
            pg_storage.finalize_run(run_id, status="completed", discovered_count=-1)
        with pytest.raises(ValueError, match="cannot exceed discovered_count"):
            pg_storage.finalize_run(
                run_id, status="completed", discovered_count=1, attempted_count=2
            )
        with pytest.raises(ValueError, match="cannot exceed fetched_count"):
            pg_storage.finalize_run(
                run_id,
                status="completed",
                discovered_count=2,
                attempted_count=2,
                fetched_count=1,
                new_snapshots_count=1,
                unchanged_count=1,
            )
        with pytest.raises(ValueError, match="cannot exceed attempted_count"):
            pg_storage.finalize_run(
                run_id,
                status="completed",
                discovered_count=2,
                attempted_count=1,
                fetched_count=2,
            )
        with pytest.raises(ValueError, match="cannot exceed attempted_count"):
            pg_storage.finalize_run(
                run_id,
                status="completed",
                discovered_count=2,
                attempted_count=1,
                skipped_count=2,
            )
        for bad_val in (True, False, 1.0, "1"):
            with pytest.raises(ValueError, match="must be an integer"):
                pg_storage.finalize_run(
                    run_id,
                    status="completed",
                    discovered_count=bad_val,  # type: ignore[arg-type]
                )

    def test_retries_exhausted_counts_as_single_failure_event(
        self, pg_storage: PostgresStorage
    ) -> None:
        attempts = 0

        async def _noop_sleep(_: float) -> None:
            return None

        async def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[601])
            if request.url.path == "/v0/item/601.json":
                attempts += 1
                return httpx.Response(503)
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(
                    pg_storage,
                    max_stories=1,
                    max_retries=2,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                await collector.collect()

        asyncio.run(run())
        assert attempts == 3

        with pg_storage._session_factory() as session:
            r = session.scalar(select(CollectionRunRecord))
            assert r is not None
            assert r.status == "completed_with_errors"
            assert r.attempted_count == 1
            assert r.failed_count == 1
            assert r.error_summary == "http_api=1"
