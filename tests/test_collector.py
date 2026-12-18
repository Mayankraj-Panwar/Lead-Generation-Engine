"""Offline tests for the Hacker News Ask HN collector using httpx.MockTransport."""

from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from pathlib import Path

import httpx
import pytest
from sqlalchemy import create_engine

from hn_collector.collector import DEFAULT_BASE_URL, HNCollector
from hn_collector.db import Base
from hn_collector.storage import PostgresStorage


@contextmanager
def _temp_storage(db_path: Path):
    engine = create_engine(f"sqlite:///{db_path}")
    Base.metadata.create_all(engine)
    try:
        with PostgresStorage(engine=engine) as storage:
            yield storage
    finally:
        engine.dispose()


async def _noop_sleep(_: float) -> None:
    return None


def _make_client(handler) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=DEFAULT_BASE_URL,
        transport=httpx.MockTransport(handler),
    )


def test_successful_discovery_and_item_retrieval(tmp_path: Path) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[101, 102, 103])
        if request.url.path == "/v0/item/101.json":
            return httpx.Response(
                200,
                json={
                    "id": 101,
                    "type": "story",
                    "by": "alice",
                    "title": "Ask HN: First",
                    "extra_field": "kept",
                },
            )
        if request.url.path == "/v0/item/102.json":
            return httpx.Response(
                200,
                json={"id": 102, "type": "story", "title": "Ask HN: Second"},
            )
        return httpx.Response(404)

    db_path = tmp_path / "test.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=2,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                summary = await collector.collect()

                assert summary.ids_discovered == 2
                assert summary.items_attempted == 2
                assert summary.items_stored == 2
                assert summary.existing_skipped == 0
                assert summary.unavailable_items == 0
                assert summary.validation_failures == 0
                assert summary.request_failures == 0
                assert storage.count_items() == 2

    asyncio.run(run())


def test_missing_deleted_and_dead_items(tmp_path: Path) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[201, 202, 203])
        if request.url.path == "/v0/item/201.json":
            return httpx.Response(200, content=b"null")
        if request.url.path == "/v0/item/202.json":
            return httpx.Response(200, json={"id": 202, "deleted": True})
        if request.url.path == "/v0/item/203.json":
            return httpx.Response(200, json={"id": 203, "dead": True})
        return httpx.Response(404)

    db_path = tmp_path / "unavailable.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=5,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                summary = await collector.collect()

                assert summary.ids_discovered == 3
                assert summary.items_attempted == 3
                assert summary.items_stored == 0
                assert summary.unavailable_items == 3
                assert summary.request_failures == 0
                assert storage.get_item(collector.source, 201)["status"] == "temporarily_unavailable"
                assert storage.get_item(collector.source, 202)["status"] == "deleted"
                assert storage.get_item(collector.source, 203)["status"] == "dead"

    asyncio.run(run())


def test_invalid_json_and_unexpected_response_shape(tmp_path: Path) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[301, 302, 303])
        if request.url.path == "/v0/item/301.json":
            return httpx.Response(200, content=b"{not valid json")
        if request.url.path == "/v0/item/302.json":
            return httpx.Response(200, json=["unexpected", "list"])
        if request.url.path == "/v0/item/303.json":
            return httpx.Response(200, json={"id": "not-an-int"})
        return httpx.Response(404)

    db_path = tmp_path / "invalid.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=5,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                summary = await collector.collect()

                assert summary.ids_discovered == 3
                assert summary.items_attempted == 3
                assert summary.items_stored == 0
                assert summary.request_failures == 1
                assert summary.validation_failures == 2

    asyncio.run(run())


def test_http_429_retry_respects_retry_after(tmp_path: Path) -> None:
    attempts = 0
    sleep_calls: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[401])
        if request.url.path == "/v0/item/401.json":
            attempts += 1
            if attempts == 1:
                return httpx.Response(429, headers={"Retry-After": "2"})
            return httpx.Response(200, json={"id": 401, "title": "Recovered"})
        return httpx.Response(404)

    db_path = tmp_path / "429.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=1,
                    max_retries=2,
                    client=client,
                    sleep_func=record_sleep,
                )
                summary = await collector.collect()

                assert attempts == 2
                assert sleep_calls == [2.0]
                assert summary.items_stored == 1
                assert summary.request_failures == 0

    asyncio.run(run())


def test_http_5xx_retry_behavior(tmp_path: Path) -> None:
    attempts = 0
    sleep_calls: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[501])
        if request.url.path == "/v0/item/501.json":
            attempts += 1
            if attempts <= 2:
                return httpx.Response(503)
            return httpx.Response(200, json={"id": 501, "title": "Back up"})
        return httpx.Response(404)

    db_path = tmp_path / "5xx.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=1,
                    max_retries=3,
                    base_backoff=0.5,
                    client=client,
                    sleep_func=record_sleep,
                )
                summary = await collector.collect()

                assert attempts == 3
                assert sleep_calls == [0.5, 1.0]
                assert summary.items_stored == 1
                assert summary.request_failures == 0

    asyncio.run(run())


def test_network_timeout_behavior(tmp_path: Path) -> None:
    attempts = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[601])
        if request.url.path == "/v0/item/601.json":
            attempts += 1
            raise httpx.ReadTimeout("Simulated timeout", request=request)
        return httpx.Response(404)

    db_path = tmp_path / "timeout.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=1,
                    max_retries=2,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                summary = await collector.collect()

                assert attempts == 3
                assert summary.items_stored == 0
                assert summary.request_failures == 1

    asyncio.run(run())


def test_duplicate_collection_and_raw_payload_preservation(tmp_path: Path) -> None:
    original_payload = '{"id":701,"title":"Original Title","extra":42}'
    updated_payload = '{"id":701,"title":"Mutated Title","extra":99}'
    use_updated = False

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[701])
        if request.url.path == "/v0/item/701.json":
            payload = updated_payload if use_updated else original_payload
            return httpx.Response(
                200,
                content=payload.encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
        return httpx.Response(404)

    db_path = tmp_path / "dedup.db"

    async def run() -> None:
        nonlocal use_updated
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=1,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                first_summary = await collector.collect()
                assert first_summary.items_stored == 1
                assert first_summary.existing_skipped == 0

                use_updated = True
                second_summary = await collector.collect()
                assert second_summary.items_stored == 0
                assert second_summary.existing_skipped == 1
                assert storage.count_items() == 1

                stored = storage.get_item(collector.source, 701)
                assert stored is not None
                assert stored["raw_payload"] == original_payload
                assert json.loads(stored["raw_payload"])["title"] == "Original Title"

    asyncio.run(run())


def test_concurrency_limits(tmp_path: Path) -> None:
    in_flight = 0
    max_observed = 0

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, max_observed
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=list(range(800, 810)))
        if request.url.path.startswith("/v0/item/"):
            in_flight += 1
            max_observed = max(max_observed, in_flight)
            await asyncio.sleep(0.02)
            in_flight -= 1
            item_id = int(request.url.path.split("/")[-1].split(".")[0])
            return httpx.Response(200, json={"id": item_id, "title": f"Item {item_id}"})
        return httpx.Response(404)

    db_path = tmp_path / "concurrency.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=10,
                    max_concurrency=3,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                summary = await collector.collect()

                assert summary.items_stored == 10
                assert max_observed <= 3
                assert max_observed > 1

    asyncio.run(run())


def test_source_identity_mismatch_and_strict_int_id(tmp_path: Path) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[901, 902, 903])
        if request.url.path == "/v0/item/901.json":
            return httpx.Response(200, json={"id": 999, "title": "Wrong ID"})
        if request.url.path == "/v0/item/902.json":
            return httpx.Response(200, json={"id": True, "title": "Bool ID"})
        if request.url.path == "/v0/item/903.json":
            return httpx.Response(200, json={"id": "903", "title": "Str ID"})
        return httpx.Response(404)

    db_path = tmp_path / "identity.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=5,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                summary = await collector.collect()

                assert summary.validation_failures == 3
                assert summary.items_stored == 0
                assert storage.count_items() == 0

    asyncio.run(run())


def test_temporarily_unavailable_retried_and_upgraded(tmp_path: Path) -> None:
    available_now = False

    async def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[1001, 1002])
        if request.url.path == "/v0/item/1001.json":
            if not available_now:
                return httpx.Response(200, content=b"null")
            return httpx.Response(200, json={"id": 1001, "title": "Now available"})
        if request.url.path == "/v0/item/1002.json":
            return httpx.Response(200, json={"id": 1002, "deleted": True})
        return httpx.Response(404)

    db_path = tmp_path / "retry_unavailable.db"

    async def run() -> None:
        nonlocal available_now
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=5,
                    client=client,
                    sleep_func=_noop_sleep,
                )
                first = await collector.collect()
                assert first.unavailable_items == 2
                assert first.items_stored == 0

                available_now = True
                second = await collector.collect()
                assert second.items_stored == 1
                assert second.existing_skipped == 1
                assert storage.get_item(collector.source, 1001)["status"] == "collected"
                assert storage.get_item(collector.source, 1002)["status"] == "deleted"

    asyncio.run(run())


def test_config_validation(tmp_path: Path) -> None:
    db_path = tmp_path / "cfg.db"
    with _temp_storage(db_path) as storage:
        with pytest.raises(ValueError):
            HNCollector(storage, max_stories=-1)
        with pytest.raises(ValueError):
            HNCollector(storage, max_concurrency=0)
        with pytest.raises(ValueError):
            HNCollector(storage, timeout=0)
        with pytest.raises(ValueError):
            HNCollector(storage, max_retries=-1)
        with pytest.raises(ValueError):
            HNCollector(storage, base_backoff=-0.1)
        with pytest.raises(ValueError):
            HNCollector(storage, max_requests_per_second=0)

        for bad_float in (float("nan"), float("inf"), float("-inf")):
            with pytest.raises(ValueError):
                HNCollector(storage, timeout=bad_float)
            with pytest.raises(ValueError):
                HNCollector(storage, base_backoff=bad_float)
            with pytest.raises(ValueError):
                HNCollector(storage, max_requests_per_second=bad_float)


def test_http_429_retry_after_http_date(tmp_path: Path) -> None:
    from datetime import datetime, timedelta, timezone
    from email.utils import format_datetime

    attempts = 0
    sleep_calls: list[float] = []

    async def record_sleep(delay: float) -> None:
        sleep_calls.append(delay)

    future_dt = datetime.now(timezone.utc) + timedelta(seconds=5)
    http_date = format_datetime(future_dt, usegmt=True)

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[1101])
        if request.url.path == "/v0/item/1101.json":
            attempts += 1
            if attempts == 1:
                return httpx.Response(429, headers={"Retry-After": http_date})
            return httpx.Response(200, json={"id": 1101, "title": "Recovered"})
        return httpx.Response(404)

    db_path = tmp_path / "http_date.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=1,
                    max_retries=2,
                    client=client,
                    sleep_func=record_sleep,
                )
                summary = await collector.collect()
                assert attempts == 2
                assert len(sleep_calls) == 1
                assert 0.0 < sleep_calls[0] <= 6.0
                assert summary.items_stored == 1

    asyncio.run(run())


def test_rate_limiting_enforces_interval(tmp_path: Path) -> None:
    now = 100.0
    request_starts: list[float] = []
    item_1201_attempts = 0

    def fake_clock() -> float:
        return now

    async def fake_sleep(delay: float) -> None:
        nonlocal now
        now += delay

    async def handler(request: httpx.Request) -> httpx.Response:
        nonlocal item_1201_attempts
        request_starts.append(fake_clock())
        if request.url.path == "/v0/askstories.json":
            return httpx.Response(200, json=[1201, 1202])
        if request.url.path == "/v0/item/1201.json":
            item_1201_attempts += 1
            if item_1201_attempts == 1:
                return httpx.Response(503)
            return httpx.Response(200, json={"id": 1201})
        if request.url.path == "/v0/item/1202.json":
            return httpx.Response(200, json={"id": 1202})
        return httpx.Response(404)

    db_path = tmp_path / "ratelimit.db"

    async def run() -> None:
        with _temp_storage(db_path) as storage:
            async with _make_client(handler) as client:
                collector = HNCollector(
                    storage,
                    max_stories=2,
                    max_concurrency=2,
                    max_retries=1,
                    base_backoff=0.1,
                    max_requests_per_second=2.0,
                    client=client,
                    sleep_func=fake_sleep,
                    clock_func=fake_clock,
                )
                summary = await collector.collect()
                assert summary.items_stored == 2
                # 1 discovery + 2 attempts for 1201 + 1 attempt for 1202 = 4 requests
                assert len(request_starts) == 4
                min_interval = 0.5
                for prev, curr in zip(request_starts, request_starts[1:]):
                    assert curr - prev >= min_interval - 1e-9

    asyncio.run(run())


def test_storage_transitions_and_permanent_immutability(tmp_path: Path) -> None:
    db_path = tmp_path / "transitions.db"
    with _temp_storage(db_path) as storage:
        source = "hacker_news_ask"

        # temporarily_unavailable -> collected
        assert storage.save_item(source, 1, "null", "temporarily_unavailable") is True
        assert storage.save_item(source, 1, '{"id":1}', "collected") is True
        assert storage.get_item(source, 1)["status"] == "collected"
        assert storage.get_item(source, 1)["raw_payload"] == '{"id":1}'

        # temporarily_unavailable -> deleted
        assert storage.save_item(source, 2, "null", "temporarily_unavailable") is True
        assert storage.save_item(source, 2, '{"id":2,"deleted":true}', "deleted") is True
        assert storage.get_item(source, 2)["status"] == "deleted"

        # temporarily_unavailable -> dead
        assert storage.save_item(source, 3, "null", "temporarily_unavailable") is True
        assert storage.save_item(source, 3, '{"id":3,"dead":true}', "dead") is True
        assert storage.get_item(source, 3)["status"] == "dead"

        # Permanent records must not be overwritten
        assert storage.save_item(source, 1, '{"id":1,"mutated":true}', "collected") is False
        assert storage.save_item(source, 2, '{"id":2,"mutated":true}', "collected") is False
        assert storage.save_item(source, 3, '{"id":3,"mutated":true}', "collected") is False
        assert storage.get_item(source, 1)["raw_payload"] == '{"id":1}'
        assert storage.get_item(source, 2)["status"] == "deleted"
        assert storage.get_item(source, 3)["status"] == "dead"


def test_cli_exit_code_on_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from hn_collector import cli
    from hn_collector.models import CollectionSummary

    async def fake_run(_args) -> dict[str, int]:
        return CollectionSummary(request_failures=1).to_dict()

    monkeypatch.setattr(cli, "_run", fake_run)
    assert cli.main(["--database-url", "postgresql+psycopg://u:p@localhost/db"]) == 1

