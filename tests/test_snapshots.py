"""Tests for incremental collection, change detection, and historical snapshots."""

from __future__ import annotations

import asyncio
import os
import threading
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from hn_collector.collector import DEFAULT_BASE_URL, HNCollector
from hn_collector.db import (
    Base,
    SourceItemRecord,
    SourceObservationRecord,
    SourceSnapshotRecord,
    create_db_engine,
)
from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash
from hn_collector.storage import PostgresStorage


def test_deterministic_hashing_key_order_missing_and_unicode() -> None:
    a = {"id": 1, "type": "story", "title": "Café — Ask HN", "by": "alice", "score": 10}
    b = {"by": "alice", "title": "Café — Ask HN", "type": "story", "id": 1, "text": None, "url": None, "kids": [2, 3]}
    assert compute_hn_content_hash(a) == compute_hn_content_hash(b)

    c = {"id": 1, "type": "story", "title": "Café — Ask HN (edited)", "by": "alice"}
    assert compute_hn_content_hash(a) != compute_hn_content_hash(c)


TEST_DATABASE_URL = os.environ.get("TEST_DATABASE_URL")


@pytest.mark.skipif(
    not TEST_DATABASE_URL,
    reason="TEST_DATABASE_URL is not set; skipping live PostgreSQL snapshot tests.",
)
class TestPostgresSnapshots:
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

    def test_first_unchanged_metadata_and_substantive_changes(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(minutes=5)
        t2 = t0 + timedelta(minutes=10)
        t3 = t0 + timedelta(minutes=15)

        p0 = '{"id":10,"type":"story","title":"Hello","by":"alice","score":1}'
        c0 = compute_hn_content_hash({"id": 10, "type": "story", "title": "Hello", "by": "alice", "score": 1})

        # 1. First observation -> 1 item, 1 observation, 1 snapshot
        r0 = pg_storage.record_observation(
            source="hn",
            item_id=10,
            raw_payload=p0,
            raw_payload_hash=compute_raw_hash(p0),
            content_hash=c0,
            status="collected",
            observed_at=t0,
            attempt_id="att-0",
        )
        assert r0.created_snapshot is True
        assert pg_storage.count_snapshots("hn", 10) == 1
        assert pg_storage.count_observations("hn", 10) == 1

        # 2. Unchanged content -> observation references existing snapshot, no new snapshot
        r1 = pg_storage.record_observation(
            source="hn",
            item_id=10,
            raw_payload=p0,
            raw_payload_hash=compute_raw_hash(p0),
            content_hash=c0,
            status="collected",
            observed_at=t1,
            attempt_id="att-1",
        )
        assert r1.created_snapshot is False
        assert r1.snapshot_id == r0.snapshot_id
        assert pg_storage.count_snapshots("hn", 10) == 1
        assert pg_storage.count_observations("hn", 10) == 2

        # 3. Metadata-only change (score=99) -> updates raw hash, no new snapshot
        p2 = '{"id":10,"type":"story","title":"Hello","by":"alice","score":99}'
        r2 = pg_storage.record_observation(
            source="hn",
            item_id=10,
            raw_payload=p2,
            raw_payload_hash=compute_raw_hash(p2),
            content_hash=c0,
            status="collected",
            observed_at=t2,
            attempt_id="att-2",
        )
        assert r2.created_snapshot is False
        assert r2.snapshot_id == r0.snapshot_id
        assert pg_storage.count_snapshots("hn", 10) == 1
        assert pg_storage.get_item("hn", 10)["latest_raw_payload_hash"] == compute_raw_hash(p2)

        # 4. Substantive change -> new snapshot
        p3 = '{"id":10,"type":"story","title":"Hello Edited","by":"alice","score":99}'
        c3 = compute_hn_content_hash({"id": 10, "type": "story", "title": "Hello Edited", "by": "alice"})
        r3 = pg_storage.record_observation(
            source="hn",
            item_id=10,
            raw_payload=p3,
            raw_payload_hash=compute_raw_hash(p3),
            content_hash=c3,
            status="collected",
            observed_at=t3,
            attempt_id="att-3",
        )
        assert r3.created_snapshot is True
        assert r3.snapshot_id != r0.snapshot_id
        assert pg_storage.count_snapshots("hn", 10) == 2
        assert pg_storage.count_observations("hn", 10) == 4
        item = pg_storage.get_item("hn", 10)
        assert item["latest_content_hash"] == c3
        assert item["last_changed_at"] == t3

    def test_deleted_dead_preserve_last_valid_content_hash(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(minutes=5)
        p0 = '{"id":20,"title":"Original"}'
        c0 = compute_hn_content_hash({"id": 20, "title": "Original"})

        pg_storage.record_observation(
            source="hn",
            item_id=20,
            raw_payload=p0,
            raw_payload_hash=compute_raw_hash(p0),
            content_hash=c0,
            status="collected",
            observed_at=t0,
            attempt_id="del-0",
        )
        r1 = pg_storage.record_observation(
            source="hn",
            item_id=20,
            raw_payload='{"id":20,"deleted":true}',
            raw_payload_hash=compute_raw_hash('{"id":20,"deleted":true}'),
            content_hash=None,
            status="deleted",
            observed_at=t1,
            attempt_id="del-1",
        )
        assert r1.created_snapshot is False
        assert r1.snapshot_id is None
        item = pg_storage.get_item("hn", 20)
        assert item["current_status"] == "deleted"
        assert item["latest_content_hash"] == c0
        assert item["last_changed_at"] == t0
        assert pg_storage.count_snapshots("hn", 20) == 1

    def test_stale_observation_and_idempotency_replay(
        self, pg_storage: PostgresStorage
    ) -> None:
        t_new = datetime(2026, 12, 18, 12, 10, 0, tzinfo=timezone.utc)
        t_old = datetime(2026, 12, 18, 12, 5, 0, tzinfo=timezone.utc)
        p_new = '{"id":30,"title":"Newer"}'
        p_old = '{"id":30,"title":"Older"}'

        r_new = pg_storage.record_observation(
            source="hn",
            item_id=30,
            raw_payload=p_new,
            raw_payload_hash=compute_raw_hash(p_new),
            content_hash=compute_hn_content_hash({"id": 30, "title": "Newer"}),
            status="collected",
            observed_at=t_new,
            attempt_id="stale-new",
        )
        assert r_new.is_stale is False

        # Out-of-order stale observation
        r_old = pg_storage.record_observation(
            source="hn",
            item_id=30,
            raw_payload=p_old,
            raw_payload_hash=compute_raw_hash(p_old),
            content_hash=compute_hn_content_hash({"id": 30, "title": "Older"}),
            status="collected",
            observed_at=t_old,
            attempt_id="stale-old",
        )
        assert r_old.is_stale is True
        assert r_old.created_snapshot is False
        assert r_old.snapshot_id is None
        assert pg_storage.count_snapshots("hn", 30) == 1
        assert pg_storage.count_observations("hn", 30) == 2

        with pg_storage._session_factory() as session:
            stale_obs = session.scalar(
                select(SourceObservationRecord).where(
                    SourceObservationRecord.attempt_id == "stale-old"
                )
            )
            assert stale_obs is not None
            assert stale_obs.is_stale is True
            assert stale_obs.raw_payload == p_old

        # Idempotent replay of same attempt_id
        r_replay = pg_storage.record_observation(
            source="hn",
            item_id=30,
            raw_payload=p_new,
            raw_payload_hash=compute_raw_hash(p_new),
            content_hash=compute_hn_content_hash({"id": 30, "title": "Newer"}),
            status="collected",
            observed_at=t_new + timedelta(seconds=1),
            attempt_id="stale-new",
        )
        assert r_replay.idempotent_replay is True
        assert pg_storage.count_observations("hn", 30) == 2

    def test_concurrent_first_time_insertion(self, pg_storage: PostgresStorage) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(milliseconds=10)
        payload = '{"id":40,"title":"Concurrent"}'
        c_hash = compute_hn_content_hash({"id": 40, "title": "Concurrent"})
        r_hash = compute_raw_hash(payload)

        barrier = threading.Barrier(2)
        results = []

        def worker(obs_time: datetime, aid: str) -> None:
            barrier.wait()
            res = pg_storage.record_observation(
                source="hn",
                item_id=40,
                raw_payload=payload,
                raw_payload_hash=r_hash,
                content_hash=c_hash,
                status="collected",
                observed_at=obs_time,
                attempt_id=aid,
            )
            results.append(res)

        th1 = threading.Thread(target=worker, args=(t0, "conc-1"))
        th2 = threading.Thread(target=worker, args=(t1, "conc-2"))
        th1.start()
        th2.start()
        th1.join()
        th2.join()

        assert len(results) == 2
        assert pg_storage.count_items("hn") == 1
        assert pg_storage.count_snapshots("hn", 40) == 1
        assert pg_storage.count_observations("hn", 40) == 2

    def test_collector_incremental_runs_against_postgres(
        self, pg_storage: PostgresStorage
    ) -> None:
        run_num = 1

        async def handler(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v0/askstories.json":
                return httpx.Response(200, json=[7001])
            if request.url.path == "/v0/item/7001.json":
                if run_num == 1:
                    return httpx.Response(200, json={"id": 7001, "title": "V1", "score": 1})
                if run_num == 2:
                    return httpx.Response(200, json={"id": 7001, "title": "V1", "score": 50})
                return httpx.Response(200, json={"id": 7001, "title": "V2", "score": 50})
            return httpx.Response(404)

        async def run() -> None:
            nonlocal run_num
            async with httpx.AsyncClient(
                base_url=DEFAULT_BASE_URL,
                transport=httpx.MockTransport(handler),
            ) as client:
                collector = HNCollector(pg_storage, max_stories=1, client=client)

                s1 = await collector.collect()
                assert s1.items_stored == 1

                run_num = 2
                s2 = await collector.collect()
                assert s2.items_stored == 0
                assert s2.existing_skipped == 1

                run_num = 3
                s3 = await collector.collect()
                assert s3.items_stored == 1

                assert pg_storage.count_snapshots(collector.source, 7001) == 2
                assert pg_storage.count_observations(collector.source, 7001) == 3

        asyncio.run(run())

    def test_concurrent_duplicate_attempt_id_across_different_items(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        p1 = '{"id":51,"title":"Item 51"}'
        p2 = '{"id":52,"title":"Item 52"}'
        c1 = compute_hn_content_hash({"id": 51, "title": "Item 51"})
        c2 = compute_hn_content_hash({"id": 52, "title": "Item 52"})

        barrier = threading.Barrier(2)
        results = []

        def worker(item_id: int, payload: str, c_hash: str) -> None:
            barrier.wait()
            res = pg_storage.record_observation(
                source="hn",
                item_id=item_id,
                raw_payload=payload,
                raw_payload_hash=compute_raw_hash(payload),
                content_hash=c_hash,
                status="collected",
                observed_at=t0,
                attempt_id="shared-attempt-id",
            )
            results.append(res)

        th1 = threading.Thread(target=worker, args=(51, p1, c1))
        th2 = threading.Thread(target=worker, args=(52, p2, c2))
        th1.start()
        th2.start()
        th1.join()
        th2.join()

        assert len(results) == 2
        winners = [r for r in results if not r.idempotent_replay]
        replays = [r for r in results if r.idempotent_replay]
        assert len(winners) == 1
        assert len(replays) == 1
        assert replays[0].snapshot_id == winners[0].snapshot_id
        assert replays[0].is_stale is False

        # Exactly one source item, one snapshot, and one observation across 51 and 52
        assert pg_storage.count_items("hn") == 1
        assert pg_storage.count_snapshots("hn", 51) + pg_storage.count_snapshots("hn", 52) == 1
        assert pg_storage.count_observations("hn", 51) + pg_storage.count_observations("hn", 52) == 1

        # Verify surviving observation belongs to the committed source item
        with pg_storage._session_factory() as session:
            obs = session.scalar(
                select(SourceObservationRecord).where(
                    SourceObservationRecord.attempt_id == "shared-attempt-id"
                )
            )
            assert obs is not None
            assert obs.snapshot_id == winners[0].snapshot_id
            committed_item = session.scalar(
                select(SourceItemRecord).where(SourceItemRecord.id == obs.source_item_id)
            )
            assert committed_item is not None
            assert committed_item.item_id in (51, 52)

        # Subsequent independent write succeeds
        p3 = '{"id":53,"title":"Item 53"}'
        r3 = pg_storage.record_observation(
            source="hn",
            item_id=53,
            raw_payload=p3,
            raw_payload_hash=compute_raw_hash(p3),
            content_hash=compute_hn_content_hash({"id": 53, "title": "Item 53"}),
            status="collected",
            observed_at=t0,
            attempt_id="independent-53",
        )
        assert r3.created_snapshot is True
        assert pg_storage.count_items("hn") == 2

    def test_unrelated_integrity_error_is_not_swallowed(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        with pytest.raises(IntegrityError):
            pg_storage.record_observation(
                source=None,  # type: ignore[arg-type]
                item_id=60,
                raw_payload='{"id":60}',
                raw_payload_hash=compute_raw_hash('{"id":60}'),
                content_hash=compute_hn_content_hash({"id": 60}),
                status="collected",
                observed_at=t0,
                attempt_id="bad-source",
            )

    def test_input_integrity_validation(self, pg_storage: PostgresStorage) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        with pytest.raises(ValueError, match="content_hash is required"):
            pg_storage.record_observation(
                source="hn",
                item_id=61,
                raw_payload='{"id":61}',
                raw_payload_hash=compute_raw_hash('{"id":61}'),
                content_hash=None,
                status="collected",
                observed_at=t0,
            )
        with pytest.raises(ValueError, match="content_hash must be None"):
            pg_storage.record_observation(
                source="hn",
                item_id=62,
                raw_payload='{"id":62,"deleted":true}',
                raw_payload_hash=compute_raw_hash('{"id":62,"deleted":true}'),
                content_hash="abc",
                status="deleted",
                observed_at=t0,
            )

    def test_save_item_uses_substantive_content_hash(
        self, pg_storage: PostgresStorage
    ) -> None:
        p1 = '{"id":70,"title":"Same","score":1}'
        p2 = '{"id":70,"title":"Same","score":99}'
        assert pg_storage.save_item("hn", 70, p1, "collected") is True
        assert pg_storage.save_item("hn", 70, p2, "collected") is True
        item = pg_storage.get_item("hn", 70)
        assert item["latest_content_hash"] != item["latest_raw_payload_hash"]
        assert pg_storage.count_snapshots("hn", 70) == 1

    def test_idempotent_replay_returns_original_snapshot_id(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
        t1 = t0 + timedelta(minutes=5)
        payload = '{"id":80,"title":"Replay Fidelity"}'
        c_hash = compute_hn_content_hash({"id": 80, "title": "Replay Fidelity"})
        r_hash = compute_raw_hash(payload)

        # 1. First observation creates a snapshot
        r1 = pg_storage.record_observation(
            source="hn",
            item_id=80,
            raw_payload=payload,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t0,
            attempt_id="replay-att-1",
        )
        assert r1.created_snapshot is True
        assert r1.snapshot_id is not None

        # 2. Replay same attempt_id -> returns original snapshot_id, no new rows
        r1_replay = pg_storage.record_observation(
            source="hn",
            item_id=80,
            raw_payload=payload,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t1,
            attempt_id="replay-att-1",
        )
        assert r1_replay.idempotent_replay is True
        assert r1_replay.snapshot_id == r1.snapshot_id
        assert r1_replay.is_stale is False
        assert pg_storage.count_items("hn") == 1
        assert pg_storage.count_snapshots("hn", 80) == 1
        assert pg_storage.count_observations("hn", 80) == 1

        # 3. Unchanged observation referencing existing snapshot, then replayed
        r2 = pg_storage.record_observation(
            source="hn",
            item_id=80,
            raw_payload=payload,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t1,
            attempt_id="replay-att-2",
        )
        assert r2.created_snapshot is False
        assert r2.snapshot_id == r1.snapshot_id

        r2_replay = pg_storage.record_observation(
            source="hn",
            item_id=80,
            raw_payload=payload,
            raw_payload_hash=r_hash,
            content_hash=c_hash,
            status="collected",
            observed_at=t1 + timedelta(minutes=1),
            attempt_id="replay-att-2",
        )
        assert r2_replay.idempotent_replay is True
        assert r2_replay.snapshot_id == r1.snapshot_id
        assert r2_replay.is_stale is False
        assert pg_storage.count_observations("hn", 80) == 2

    def test_equal_timestamp_treated_as_stale_preserving_authoritative_state(
        self, pg_storage: PostgresStorage
    ) -> None:
        t0 = datetime(2026, 12, 19, 12, 0, 0, tzinfo=timezone.utc)
        p_first = '{"id":81,"title":"First"}'
        p_tie = '{"id":81,"title":"Tie"}'

        r_first = pg_storage.record_observation(
            source="hn",
            item_id=81,
            raw_payload=p_first,
            raw_payload_hash=compute_raw_hash(p_first),
            content_hash=compute_hn_content_hash({"id": 81, "title": "First"}),
            status="collected",
            observed_at=t0,
            attempt_id="tie-1",
        )
        assert r_first.is_stale is False
        assert r_first.created_snapshot is True

        # Exact same timestamp -> deterministically treated as stale, does not overwrite
        r_tie = pg_storage.record_observation(
            source="hn",
            item_id=81,
            raw_payload=p_tie,
            raw_payload_hash=compute_raw_hash(p_tie),
            content_hash=compute_hn_content_hash({"id": 81, "title": "Tie"}),
            status="collected",
            observed_at=t0,
            attempt_id="tie-2",
        )
        assert r_tie.is_stale is True
        assert r_tie.created_snapshot is False
        assert pg_storage.get_item("hn", 81)["raw_payload"] == p_first
        assert pg_storage.count_snapshots("hn", 81) == 1
        assert pg_storage.count_observations("hn", 81) == 2

        # Strictly newer timestamp -> updates authoritative state and creates snapshot
        p_newer = '{"id":81,"title":"Newer"}'
        r_newer = pg_storage.record_observation(
            source="hn",
            item_id=81,
            raw_payload=p_newer,
            raw_payload_hash=compute_raw_hash(p_newer),
            content_hash=compute_hn_content_hash({"id": 81, "title": "Newer"}),
            status="collected",
            observed_at=t0 + timedelta(microseconds=1),
            attempt_id="tie-3",
        )
        assert r_newer.is_stale is False
        assert r_newer.created_snapshot is True
        assert pg_storage.get_item("hn", 81)["raw_payload"] == p_newer
        assert pg_storage.count_snapshots("hn", 81) == 2
