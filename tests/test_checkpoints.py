"""PostgreSQL integration tests for durable checkpoints and resumable collection."""

from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone

import httpx
import pytest

from hn_collector.collector import DEFAULT_BASE_URL, HNCollector
from hn_collector.db import Base, create_db_engine
from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash
from hn_collector.storage import PostgresStorage

TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")


@pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; skipping live PostgreSQL checkpoint tests.",
)
class TestCheckpointsAndResume:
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

    def test_discovery_persists_unique_checkpoints_and_updates_states(
        self, pg_storage: PostgresStorage
    ) -> None:
        # Pre-seed item 102 as deleted (terminal)
        pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=102,
            raw_payload='{"id":102,"deleted":true}',
            raw_payload_hash=compute_raw_hash('{"id":102,"deleted":true}'),
            content_hash=None,
            status="deleted",
            observed_at=datetime.now(timezone.utc),
        )

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[101, 101, 102, 103])
            if request.url.path == "/v0/item/101.json":
                return httpx.Response(200, json={"id": 101, "title": "One"})
            if request.url.path == "/v0/item/103.json":
                return httpx.Response(404)
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=10, client=client)
                await collector.collect()

        asyncio.run(run())

        cp_101 = pg_storage.get_checkpoint(1, 101)
        cp_102 = pg_storage.get_checkpoint(1, 102)
        cp_103 = pg_storage.get_checkpoint(1, 103)
        assert cp_101 is not None and cp_101["status"] == "succeeded"
        assert cp_102 is not None and cp_102["status"] == "skipped"
        assert cp_103 is not None and cp_103["status"] == "failed"
        assert cp_103["last_error_category"] == "http_api"

        run_row = pg_storage.get_run(1)
        assert run_row["discovered_count"] == 3
        assert run_row["new_snapshots_count"] == 1
        assert run_row["skipped_count"] == 1
        assert run_row["failed_count"] == 1

    def test_crash_after_discovery_and_resume(
        self, pg_storage: PostgresStorage
    ) -> None:
        run_id = pg_storage.create_run("hacker_news_ask")
        tok = pg_storage.acquire_run_lease(run_id, "init-owner")
        pg_storage.save_run_checkpoints(run_id, [201, 202], lease_token=tok)
        pg_storage.release_run_lease(run_id, tok)

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/item/201.json":
                return httpx.Response(200, json={"id": 201, "title": "Resumed 1"})
            if request.url.path == "/v0/item/202.json":
                return httpx.Response(200, json={"id": 202, "title": "Resumed 2"})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, client=client)
                await collector.collect(resume_run_id=run_id)

        asyncio.run(run())
        run_row = pg_storage.get_run(run_id)
        assert run_row["status"] == "completed"
        assert run_row["discovered_count"] == 2
        assert run_row["new_snapshots_count"] == 2

    def test_crash_after_observation_commit_reuses_attempt_id_no_duplicate_obs(
        self, pg_storage: PostgresStorage
    ) -> None:
        run_id = pg_storage.create_run("hacker_news_ask")
        tok = pg_storage.acquire_run_lease(run_id, "crashed-worker")
        pg_storage.save_run_checkpoints(run_id, [301, 302], lease_token=tok)

        # Simulate: 301 was claimed, observation committed, then process crashed before complete_checkpoint
        attempt_301 = pg_storage.claim_checkpoint(run_id, 301, lease_token=tok)
        payload_301 = '{"id":301,"title":"Already Observed"}'
        pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=301,
            raw_payload=payload_301,
            raw_payload_hash=compute_raw_hash(payload_301),
            content_hash=compute_hn_content_hash({"id": 301, "title": "Already Observed"}),
            status="collected",
            observed_at=datetime.now(timezone.utc),
            attempt_id=attempt_301,
            run_id=run_id,
            lease_token=tok,
        )

        # Simulate: 302 was already succeeded before crash (must NOT be refetched)
        attempt_302 = pg_storage.claim_checkpoint(run_id, 302, lease_token=tok)
        payload_302 = '{"id":302,"title":"Done"}'
        pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=302,
            raw_payload=payload_302,
            raw_payload_hash=compute_raw_hash(payload_302),
            content_hash=compute_hn_content_hash({"id": 302, "title": "Done"}),
            status="collected",
            observed_at=datetime.now(timezone.utc),
            attempt_id=attempt_302,
            run_id=run_id,
            lease_token=tok,
        )
        pg_storage.complete_checkpoint(
            run_id, 302, status="succeeded", fetched=True, created_snapshot=True, lease_token=tok
        )
        pg_storage.release_run_lease(run_id, tok)

        fetched_urls: list[str] = []

        async def handler(request: httpx.Request) -> httpx.Response:
            fetched_urls.append(request.url.path)
            if request.url.path == "/v0/item/301.json":
                return httpx.Response(200, json={"id": 301, "title": "Already Observed"})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, client=client)
                await collector.collect(resume_run_id=run_id)

        asyncio.run(run())

        # 302 was not refetched, 301 reused attempt_301 so no duplicate observation was created
        assert fetched_urls == ["/v0/item/301.json"]
        assert pg_storage.count_observations("hacker_news_ask", 301) == 1
        assert pg_storage.count_snapshots("hacker_news_ask", 301) == 1
        cp_301 = pg_storage.get_checkpoint(run_id, 301)
        assert cp_301["active_attempt_id"] == attempt_301
        assert cp_301["status"] == "succeeded"

    def test_resume_validation_rejects_invalid_runs(
        self, pg_storage: PostgresStorage
    ) -> None:
        # Nonexistent run
        async def run_nonexistent() -> None:
            collector = HNCollector(pg_storage)
            with pytest.raises(ValueError, match="does not exist"):
                await collector.collect(resume_run_id=9999)

        asyncio.run(run_nonexistent())

        # Finalized run
        run_id = pg_storage.create_run("hacker_news_ask")
        pg_storage.finalize_run(run_id, status="completed")

        async def run_finalized() -> None:
            collector = HNCollector(pg_storage)
            with pytest.raises(ValueError, match="cannot be resumed"):
                await collector.collect(resume_run_id=run_id)

        asyncio.run(run_finalized())

        # Wrong source
        other_run_id = pg_storage.create_run("other_source")

        async def run_wrong_source() -> None:
            collector = HNCollector(pg_storage, source="hacker_news_ask")
            with pytest.raises(ValueError, match="belongs to source"):
                await collector.collect(resume_run_id=other_run_id)

        asyncio.run(run_wrong_source())

    def test_replay_preserves_created_snapshot_true_and_false(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(minutes=5) if "timedelta" in globals() else datetime(2026, 12, 18, 12, 5, 0, tzinfo=timezone.utc)
        t_stale = datetime(2026, 12, 18, 11, 55, 0, tzinfo=timezone.utc)
        p = '{"id":501,"title":"Replay"}'
        c_hash = compute_hn_content_hash({"id": 501, "title": "Replay"})
        r_hash = compute_raw_hash(p)

        r1 = pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=501,
            raw_payload=p,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t0,
            attempt_id="rep-1",
        )
        assert r1.created_snapshot is True

        r1_replay = pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=501,
            raw_payload=p,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t1,
            attempt_id="rep-1",
        )
        assert r1_replay.idempotent_replay is True
        assert r1_replay.created_snapshot is True
        assert pg_storage.count_observations("hacker_news_ask", 501) == 1
        assert pg_storage.count_snapshots("hacker_news_ask", 501) == 1

        # Unchanged observation replay -> created_snapshot=False
        r2 = pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=501,
            raw_payload=p,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t1,
            attempt_id="rep-2",
        )
        assert r2.created_snapshot is False
        r2_replay = pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=501,
            raw_payload=p,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t1,
            attempt_id="rep-2",
        )
        assert r2_replay.idempotent_replay is True
        assert r2_replay.created_snapshot is False

        # Stale observation replay -> is_stale=True, created_snapshot=False
        r3 = pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=501,
            raw_payload=p,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t_stale,
            attempt_id="rep-3",
        )
        assert r3.is_stale is True
        r3_replay = pg_storage.record_observation(
            source="hacker_news_ask",
            item_id=501,
            raw_payload=p,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t_stale,
            attempt_id="rep-3",
        )
        assert r3_replay.idempotent_replay is True
        assert r3_replay.is_stale is True
        assert r3_replay.created_snapshot is False

    def test_empty_discovery_and_incomplete_discovery_resume(
        self, pg_storage: PostgresStorage
    ) -> None:
        # 1. Successful empty discovery
        async def empty_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[])
            return httpx.Response(404)

        async def run_empty() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(empty_handler),
            ) as client:
                collector = HNCollector(pg_storage, client=client)
                await collector.collect()

        asyncio.run(run_empty())
        r1 = pg_storage.get_run(1)
        assert r1["status"] == "completed"
        assert r1["discovery_completed"] is True
        assert r1["discovered_count"] == 0

        # 2. Incomplete discovery (discovery_completed=False) -> resume runs discovery
        run_id = pg_storage.create_run("hacker_news_ask")
        assert pg_storage.get_run(run_id)["discovery_completed"] is False

        async def resume_handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[601])
            if request.url.path == "/v0/item/601.json":
                return httpx.Response(200, json={"id": 601, "title": "Recovered"})
            return httpx.Response(404)

        async def run_resume() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(resume_handler),
            ) as client:
                collector = HNCollector(pg_storage, client=client)
                await collector.collect(resume_run_id=run_id)

        asyncio.run(run_resume())
        r2 = pg_storage.get_run(run_id)
        assert r2["status"] == "completed"
        assert r2["discovery_completed"] is True
        assert r2["discovered_count"] == 1
        assert r2["new_snapshots_count"] == 1

    def test_checkpoint_lifecycle_transitions_and_validation(
        self, pg_storage: PostgresStorage
    ) -> None:
        from hn_collector.storage import StorageError

        run_id = pg_storage.create_run("hacker_news_ask")
        tok = pg_storage.acquire_run_lease(run_id, "worker")
        pg_storage.save_run_checkpoints(run_id, [701, 702], lease_token=tok)

        # Cannot complete a pending checkpoint directly
        with pytest.raises(StorageError, match="expected 'in_progress'"):
            pg_storage.complete_checkpoint(run_id, 701, status="succeeded", lease_token=tok)

        pg_storage.claim_checkpoint(run_id, 701, lease_token=tok)
        # Cannot set both created_snapshot and unchanged
        with pytest.raises(ValueError, match="cannot have both"):
            pg_storage.complete_checkpoint(
                run_id,
                701,
                status="succeeded",
                fetched=True,
                created_snapshot=True,
                unchanged=True,
                lease_token=tok,
            )

        pg_storage.complete_checkpoint(
            run_id, 701, status="succeeded", fetched=True, created_snapshot=True, lease_token=tok
        )
        # Cannot re-claim or overwrite terminal checkpoint
        with pytest.raises(StorageError, match="Cannot claim terminal checkpoint"):
            pg_storage.claim_checkpoint(run_id, 701, lease_token=tok)
        with pytest.raises(StorageError, match="expected 'in_progress'"):
            pg_storage.complete_checkpoint(run_id, 701, status="failed", lease_token=tok)

    def test_uncertain_checkpoint_completion_preserves_in_progress_and_recovers(
        self, pg_storage: PostgresStorage, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        run_id = pg_storage.create_run("hacker_news_ask")
        tok = pg_storage.acquire_run_lease(run_id, "worker-1")
        pg_storage.save_run_checkpoints(run_id, [801], lease_token=tok)
        pg_storage.release_run_lease(run_id, tok)

        from hn_collector.storage import StorageError

        def flaky_complete(*_args, **_kwargs):
            raise StorageError("Lost DB ack after observation commit")

        monkeypatch.setattr(pg_storage, "complete_checkpoint", flaky_complete)

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/item/801.json":
                return httpx.Response(200, json={"id": 801, "title": "Uncertain"})
            return httpx.Response(404)

        async def run_first() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, client=client)
                await collector.collect(resume_run_id=run_id)

        asyncio.run(run_first())
        # Checkpoint must remain in_progress, run must remain running (no manual DB repair needed)
        cp = pg_storage.get_checkpoint(run_id, 801)
        assert cp["status"] == "in_progress"
        assert cp["active_attempt_id"] is not None
        assert pg_storage.get_run(run_id)["status"] == "running"
        assert pg_storage.count_observations("hacker_news_ask", 801) == 1

        # Natural resume without manual DB repair
        monkeypatch.undo()
        asyncio.run(run_first())
        cp_after = pg_storage.get_checkpoint(run_id, 801)
        assert cp_after["status"] == "succeeded"
        assert cp_after["created_snapshot"] is True
        assert pg_storage.get_run(run_id)["status"] == "completed"
        assert pg_storage.count_observations("hacker_news_ask", 801) == 1
        assert pg_storage.count_snapshots("hacker_news_ask", 801) == 1

    def test_exclusive_run_lease_and_fencing_token(
        self, pg_storage: PostgresStorage
    ) -> None:
        from hn_collector.storage import RunOwnershipError

        run_id = pg_storage.create_run("hacker_news_ask")
        token1 = pg_storage.acquire_run_lease(run_id, "worker-1", lease_seconds=60.0)
        pg_storage.save_run_checkpoints(run_id, [901], lease_token=token1)
        # Second worker rejected while lease is active
        with pytest.raises(RunOwnershipError, match="currently owned"):
            pg_storage.acquire_run_lease(run_id, "worker-2", lease_seconds=60.0)

        # Renewal preserves token and owner
        pg_storage.renew_run_lease(run_id, "worker-1", token1, lease_seconds=60.0)
        assert pg_storage.get_run(run_id)["lease_token"] == token1

        # Simulate lease expiry
        from sqlalchemy import update
        from hn_collector.db import CollectionRunRecord

        with pg_storage._session_factory() as session, session.begin():
            session.execute(
                update(CollectionRunRecord)
                .where(CollectionRunRecord.id == run_id)
                .values(lease_expires_at=datetime(2020, 1, 1, tzinfo=timezone.utc))
            )

        token2 = pg_storage.acquire_run_lease(run_id, "worker-2", lease_seconds=60.0)
        assert token2 > token1

        # Former owner with stale token1 cannot modify checkpoints, observations, or finalize
        with pytest.raises(RunOwnershipError, match="Stale or invalid lease_token"):
            pg_storage.claim_checkpoint(run_id, 901, lease_token=token1)
        with pytest.raises(RunOwnershipError, match="Stale or invalid lease_token"):
            pg_storage.record_observation(
                source="hacker_news_ask",
                item_id=901,
                raw_payload='{"id":901}',
                raw_payload_hash=compute_raw_hash('{"id":901}'),
                content_hash=compute_hn_content_hash({"id": 901}),
                status="collected",
                observed_at=datetime.now(timezone.utc),
                run_id=run_id,
                lease_token=token1,
            )
        with pytest.raises(RunOwnershipError, match="Stale or invalid lease_token"):
            pg_storage.finalize_run_if_complete(run_id, lease_token=token1)

        # Atomic finalization rejected while checkpoints are pending
        assert pg_storage.finalize_run_if_complete(run_id, lease_token=token2) is False
        assert pg_storage.release_run_lease(run_id, token2) is True

    def test_deleted_or_dead_item_marked_skipped_not_succeeded(
        self, pg_storage: PostgresStorage
    ) -> None:
        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[951])
            if request.url.path == "/v0/item/951.json":
                return httpx.Response(200, json={"id": 951, "deleted": True})
            return httpx.Response(404)

        async def run() -> None:
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, client=client)
                await collector.collect()

        asyncio.run(run())
        cp = pg_storage.get_checkpoint(1, 951)
        assert cp["status"] == "skipped"
        assert cp["fetched"] is True
        run_row = pg_storage.get_run(1)
        assert run_row["skipped_count"] == 1
        assert run_row["new_snapshots_count"] == 0
