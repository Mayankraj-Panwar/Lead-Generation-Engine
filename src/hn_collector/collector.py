"""Asynchronous Hacker News Ask HN API collector."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash
from hn_collector.models import CollectionSummary, HNItem
from hn_collector.storage import PostgresStorage, StorageError

logger = logging.getLogger(__name__)

DEFAULT_BASE_URL = "https://hacker-news.firebaseio.com/v0/"
DEFAULT_SOURCE = "hacker_news_ask"
# Hacker News–specific terminal lifecycle states.
TERMINAL_STATUSES = frozenset({"deleted", "dead"})


class NonRetryableError(Exception):
    """Raised when an error should not be retried."""


class HNCollector:
    """Collects Ask HN stories from the official Hacker News Firebase API."""

    def __init__(
        self,
        storage: PostgresStorage,
        *,
        base_url: str = DEFAULT_BASE_URL,
        source: str = DEFAULT_SOURCE,
        max_stories: int = 30,
        max_concurrency: int = 5,
        timeout: float = 10.0,
        max_retries: int = 3,
        base_backoff: float = 0.5,
        max_requests_per_second: float | None = None,
        client: httpx.AsyncClient | None = None,
        sleep_func: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock_func: Callable[[], float] = time.monotonic,
    ) -> None:
        if max_stories < 0:
            raise ValueError("max_stories must be >= 0")
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and > 0")
        if max_retries < 0:
            raise ValueError("max_retries must be >= 0")
        if not math.isfinite(base_backoff) or base_backoff < 0:
            raise ValueError("base_backoff must be finite and >= 0")
        if max_requests_per_second is not None and (
            not math.isfinite(max_requests_per_second) or max_requests_per_second <= 0
        ):
            raise ValueError("max_requests_per_second must be finite and > 0")
        if not base_url.endswith("/"):
            base_url = f"{base_url}/"
        self.storage = storage
        self.base_url = base_url
        self.source = source
        self.max_stories = max_stories
        self.max_concurrency = max_concurrency
        self.timeout = httpx.Timeout(timeout)
        self.max_retries = max_retries
        self.base_backoff = base_backoff
        self.max_requests_per_second = max_requests_per_second
        self._external_client = client
        self._sleep = sleep_func
        self._clock = clock_func
        self._rate_lock = asyncio.Lock()
        self._last_request_at: float | None = None

    def _build_client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.base_url,
            timeout=self.timeout,
            headers={"Accept": "application/json"},
        )

    async def _request_json(
        self, client: httpx.AsyncClient, path: str
    ) -> tuple[Any, str, datetime]:
        """Fetch a relative path with bounded retries and exponential backoff.

        Returns ``(parsed_json, raw_text, observed_at)`` where ``observed_at``
        is the UTC timestamp captured immediately after reading the response.
        """
        last_error: Exception | None = None

        for attempt in range(self.max_retries + 1):
            await self._wait_for_rate_limit()
            try:
                response = await client.get(path)
            except (httpx.TimeoutException, httpx.NetworkError) as exc:
                last_error = exc
                if attempt >= self.max_retries:
                    raise
                delay = self.base_backoff * (2**attempt)
                logger.warning(
                    "Retryable network/timeout error for %s (attempt %d/%d): %s",
                    path,
                    attempt + 1,
                    self.max_retries + 1,
                    exc,
                )
                await self._sleep(delay)
                continue

            if response.status_code == 429:
                if attempt >= self.max_retries:
                    response.raise_for_status()
                delay = self._parse_retry_after(response.headers.get("Retry-After"))
                if delay is None:
                    delay = self.base_backoff * (2**attempt)
                logger.warning(
                    "Rate limited (429) for %s; sleeping %.2fs (attempt %d/%d)",
                    path,
                    delay,
                    attempt + 1,
                    self.max_retries + 1,
                )
                await self._sleep(delay)
                continue

            if 500 <= response.status_code < 600:
                if attempt >= self.max_retries:
                    response.raise_for_status()
                delay = self.base_backoff * (2**attempt)
                logger.warning(
                    "Server error (%d) for %s; sleeping %.2fs (attempt %d/%d)",
                    response.status_code,
                    path,
                    delay,
                    attempt + 1,
                    self.max_retries + 1,
                )
                await self._sleep(delay)
                continue

            if response.status_code >= 400:
                raise NonRetryableError(
                    f"HTTP {response.status_code} for {path}"
                )

            raw_text = response.text
            try:
                parsed = response.json()
            except (json.JSONDecodeError, ValueError) as exc:
                raise NonRetryableError(f"Invalid JSON for {path}: {exc}") from exc

            observed_at = datetime.now(timezone.utc)
            return parsed, raw_text, observed_at

        if last_error is not None:
            raise last_error
        raise RuntimeError(f"Exhausted retries for {path}")

    async def _wait_for_rate_limit(self) -> None:
        if self.max_requests_per_second is None:
            return
        min_interval = 1.0 / self.max_requests_per_second
        async with self._rate_lock:
            now = self._clock()
            if self._last_request_at is not None:
                elapsed = now - self._last_request_at
                if elapsed < min_interval:
                    await self._sleep(min_interval - elapsed)
                    now = self._clock()
            self._last_request_at = now

    @staticmethod
    def _parse_retry_after(header_value: str | None) -> float | None:
        if not header_value:
            return None
        stripped = header_value.strip()
        try:
            seconds = float(stripped)
            return max(0.0, seconds)
        except ValueError:
            pass
        try:
            retry_dt = parsedate_to_datetime(stripped)
        except (TypeError, ValueError):
            return None
        if retry_dt.tzinfo is None:
            retry_dt = retry_dt.replace(tzinfo=timezone.utc)
        delta = (retry_dt - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delta)

    async def discover_story_ids(self, client: httpx.AsyncClient) -> list[int]:
        """Fetch and validate the Ask HN story ID list."""
        parsed, _, _ = await self._request_json(client, "askstories.json")
        if not isinstance(parsed, list):
            raise NonRetryableError(
                f"Expected list of story IDs, got {type(parsed).__name__}"
            )
        story_ids = [item for item in parsed if isinstance(item, int) and not isinstance(item, bool)]
        if len(story_ids) != len(parsed):
            raise NonRetryableError("Story ID list contained non-integer values")
        # Deduplicate while preserving order so duplicate feed IDs cannot inflate counters
        unique_ids = list(dict.fromkeys(story_ids))
        return unique_ids[: self.max_stories]

    @staticmethod
    def _classify_request_error(exc: Exception) -> str:
        if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError)):
            return "network_timeout"
        if isinstance(exc, httpx.HTTPStatusError):
            return "http_api"
        if isinstance(exc, NonRetryableError):
            msg = str(exc)
            if msg.startswith("HTTP "):
                return "http_api"
            return "invalid_response"
        if isinstance(exc, (SQLAlchemyError, StorageError)):
            return "database"
        return "unexpected"

    async def _collect_single_item(
        self,
        client: httpx.AsyncClient,
        semaphore: asyncio.Semaphore,
        item_id: int,
        summary: CollectionSummary,
        lock: asyncio.Lock,
        *,
        run_id: int | None = None,
        run_stats: dict[str, Any] | None = None,
    ) -> None:
        async with semaphore:
            async with lock:
                summary.items_attempted += 1

            try:
                existing_status = self.storage.get_item_status(self.source, item_id)
            except (SQLAlchemyError, StorageError) as exc:
                logger.error("Database error checking status for item %d: %s", item_id, exc)
                async with lock:
                    summary.request_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"]["database"] = (
                            run_stats["failure_categories"].get("database", 0) + 1
                        )
                return
            if existing_status in TERMINAL_STATUSES:
                async with lock:
                    summary.existing_skipped += 1
                    if run_stats is not None:
                        run_stats["skipped_count"] += 1
                return

            attempt_id = str(uuid.uuid4())
            try:
                parsed, raw_text, observed_at = await self._request_json(
                    client, f"item/{item_id}.json"
                )
            except (httpx.HTTPError, NonRetryableError) as exc:
                logger.error("Request failed for item %d: %s", item_id, exc)
                category = self._classify_request_error(exc)
                async with lock:
                    summary.request_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"][category] = (
                            run_stats["failure_categories"].get(category, 0) + 1
                        )
                return

            raw_hash = compute_raw_hash(raw_text)

            try:
                if parsed is None:
                    self.storage.record_observation(
                        source=self.source,
                        item_id=item_id,
                        raw_payload=raw_text,
                        raw_payload_hash=raw_hash,
                        content_hash=None,
                        status="temporarily_unavailable",
                        observed_at=observed_at,
                        attempt_id=attempt_id,
                        run_id=run_id,
                    )
                    async with lock:
                        summary.unavailable_items += 1
                        if run_stats is not None:
                            run_stats["fetched_count"] += 1
                    return

                if not isinstance(parsed, dict):
                    logger.error(
                        "Unexpected item shape for %d: %s",
                        item_id,
                        type(parsed).__name__,
                    )
                    async with lock:
                        summary.validation_failures += 1
                        if run_stats is not None:
                            run_stats["failure_categories"]["invalid_response"] = (
                                run_stats["failure_categories"].get("invalid_response", 0) + 1
                            )
                    return

                try:
                    item = HNItem.model_validate(parsed)
                except ValidationError as exc:
                    logger.error("Validation failed for item %d: %s", item_id, exc)
                    async with lock:
                        summary.validation_failures += 1
                        if run_stats is not None:
                            run_stats["failure_categories"]["validation"] = (
                                run_stats["failure_categories"].get("validation", 0) + 1
                            )
                    return

                if item.id != item_id:
                    logger.error(
                        "Mismatched item ID: requested %d, got %d",
                        item_id,
                        item.id,
                    )
                    async with lock:
                        summary.validation_failures += 1
                        if run_stats is not None:
                            run_stats["failure_categories"]["validation"] = (
                                run_stats["failure_categories"].get("validation", 0) + 1
                            )
                    return

                if item.is_unavailable:
                    unavailable_status = "deleted" if item.deleted else "dead"
                    self.storage.record_observation(
                        source=self.source,
                        item_id=item_id,
                        raw_payload=raw_text,
                        raw_payload_hash=raw_hash,
                        content_hash=None,
                        status=unavailable_status,
                        observed_at=observed_at,
                        attempt_id=attempt_id,
                        run_id=run_id,
                    )
                    async with lock:
                        summary.unavailable_items += 1
                        if run_stats is not None:
                            run_stats["fetched_count"] += 1
                    return

                content_hash = compute_hn_content_hash(parsed)
                result = self.storage.record_observation(
                    source=self.source,
                    item_id=item_id,
                    raw_payload=raw_text,
                    raw_payload_hash=raw_hash,
                    content_hash=content_hash,
                    status="collected",
                    observed_at=observed_at,
                    attempt_id=attempt_id,
                    run_id=run_id,
                )
            except (SQLAlchemyError, StorageError) as exc:
                logger.error("Database error persisting item %d: %s", item_id, exc)
                async with lock:
                    summary.request_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"]["database"] = (
                            run_stats["failure_categories"].get("database", 0) + 1
                        )
                return
            async with lock:
                if run_stats is not None:
                    run_stats["fetched_count"] += 1
                if result.created_snapshot:
                    summary.items_stored += 1
                else:
                    summary.existing_skipped += 1
                    if run_stats is not None and not result.is_stale and not result.idempotent_replay:
                        run_stats["unchanged_count"] += 1

    async def collect(self) -> CollectionSummary:
        """Run a full Ask HN discovery and item collection cycle."""
        summary = CollectionSummary()
        semaphore = asyncio.Semaphore(self.max_concurrency)
        lock = asyncio.Lock()
        run_id = self.storage.create_run(self.source)
        run_stats: dict[str, Any] = {
            "fetched_count": 0,
            "unchanged_count": 0,
            "skipped_count": 0,
            "discovery_failed": False,
            "failure_categories": {},
            "unexpected_error": None,
        }

        try:
            if self._external_client is not None:
                return await self._run_with_client(
                    self._external_client,
                    semaphore,
                    lock,
                    summary,
                    run_id=run_id,
                    run_stats=run_stats,
                )

            async with self._build_client() as client:
                return await self._run_with_client(
                    client,
                    semaphore,
                    lock,
                    summary,
                    run_id=run_id,
                    run_stats=run_stats,
                )
        except asyncio.CancelledError:
            run_stats["unexpected_error"] = "cancelled: CancelledError"
            raise
        except Exception as exc:
            run_stats["unexpected_error"] = f"unexpected: {type(exc).__name__}"
            raise
        finally:
            failed_count = (
                summary.request_failures
                + summary.validation_failures
                + (1 if run_stats["unexpected_error"] is not None else 0)
            )
            if run_stats["unexpected_error"] is not None or run_stats["discovery_failed"]:
                final_status = "failed"
            elif failed_count > 0:
                final_status = "completed_with_errors"
            else:
                final_status = "completed"

            parts: list[str] = []
            if run_stats["unexpected_error"]:
                parts.append(run_stats["unexpected_error"])
            for cat, count in sorted(run_stats["failure_categories"].items()):
                parts.append(f"{cat}={count}")
            error_summary = "; ".join(parts) if parts else None

            try:
                self.storage.finalize_run(
                    run_id,
                    status=final_status,
                    discovered_count=summary.ids_discovered,
                    attempted_count=summary.items_attempted,
                    fetched_count=run_stats["fetched_count"],
                    new_snapshots_count=summary.items_stored,
                    unchanged_count=run_stats["unchanged_count"],
                    skipped_count=run_stats["skipped_count"],
                    failed_count=failed_count,
                    error_summary=error_summary,
                )
            except Exception as finalize_exc:
                logger.exception(
                    "Failed to finalize collection run %d: %s",
                    run_id,
                    type(finalize_exc).__name__,
                )

    async def _run_with_client(
        self,
        client: httpx.AsyncClient,
        semaphore: asyncio.Semaphore,
        lock: asyncio.Lock,
        summary: CollectionSummary,
        *,
        run_id: int | None = None,
        run_stats: dict[str, Any] | None = None,
    ) -> CollectionSummary:
        try:
            story_ids = await self.discover_story_ids(client)
        except (httpx.HTTPError, NonRetryableError) as exc:
            logger.error("Story discovery failed: %s", exc)
            summary.request_failures += 1
            if run_stats is not None:
                run_stats["discovery_failed"] = True
                cat = self._classify_request_error(exc)
                run_stats["failure_categories"][cat] = (
                    run_stats["failure_categories"].get(cat, 0) + 1
                )
            return summary

        summary.ids_discovered = len(story_ids)
        if not story_ids:
            return summary

        tasks = [
            asyncio.create_task(
                self._collect_single_item(
                    client,
                    semaphore,
                    item_id,
                    summary,
                    lock,
                    run_id=run_id,
                    run_stats=run_stats,
                )
            )
            for item_id in story_ids
        ]
        try:
            await asyncio.gather(*tasks)
        except BaseException:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            raise
        return summary
