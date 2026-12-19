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
from urllib.parse import urlsplit

import httpx
from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError

from hn_collector.hashing import compute_raw_hash
from hn_collector.models import CollectionSummary
from hn_collector.sources import (
    AdapterConfigError,
    DisabledSourceError,
    DiscoveryError,
    HackerNewsAskAdapter,
    IngestedItem,
    InvalidSourceResponseError,
    NormalizationError,
    RetrievalError,
    SourceAdapter,
    SourceMetadata,
    SourceRegistry,
)
from hn_collector.storage import PostgresStorage, RunOwnershipError, StorageError

logger = logging.getLogger(__name__)

DEFAULT_BASE_URL = "https://hacker-news.firebaseio.com/v0/"
DEFAULT_SOURCE = "hacker_news_ask"
# Hacker News–specific terminal lifecycle states.
TERMINAL_STATUSES = frozenset({"deleted", "dead"})


class NonRetryableError(Exception):
    """Raised when an error should not be retried."""


class _RetryingClientProxy:
    """Thin proxy exposing ``get(path)`` backed by HNCollector's retry/rate-limit loop."""

    def __init__(self, collector: HNCollector, client: httpx.AsyncClient) -> None:
        self._collector = collector
        self._client = client

    async def get(self, path: str, **kwargs: Any) -> httpx.Response:
        return await self._collector._request_response(self._client, path, **kwargs)


class HNCollector:
    """Collects Ask HN stories from the official Hacker News Firebase API."""

    def __init__(
        self,
        storage: PostgresStorage,
        *,
        base_url: str | None = None,
        source: str = DEFAULT_SOURCE,
        max_stories: int = 30,
        max_concurrency: int = 5,
        timeout: float = 10.0,
        max_retries: int = 3,
        base_backoff: float = 0.5,
        max_requests_per_second: float | None = None,
        lease_seconds: float = 60.0,
        lease_renew_interval: float = 20.0,
        client: httpx.AsyncClient | None = None,
        sleep_func: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock_func: Callable[[], float] = time.monotonic,
        registry: SourceRegistry | None = None,
        adapter: SourceAdapter | None = None,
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
        self.storage = storage
        self.source = source
        if adapter is not None:
            self.adapter = adapter
        elif registry is not None:
            self.adapter = registry.get(source)
        else:
            default_registry = SourceRegistry()
            default_registry.register(
                HackerNewsAskAdapter(
                    SourceMetadata(
                        source_id=source,
                        name="Hacker News Ask HN",
                        description="Official Hacker News Firebase API Ask HN stories.",
                        collection_method="api",
                        enabled=True,
                        supports_discovery=True,
                        supports_item_retrieval=True,
                        base_url=DEFAULT_BASE_URL,
                        max_requests_per_second=max_requests_per_second,
                    )
                )
            )
            self.adapter = default_registry.get(source)

        # Validate both registry-resolved and directly injected adapters uniformly.
        if not isinstance(self.adapter, SourceAdapter):
            raise AdapterConfigError(
                f"Adapter {self.adapter!r} does not implement the SourceAdapter protocol"
            )
        if not self.adapter.metadata.enabled:
            raise DisabledSourceError(f"Source {self.adapter.metadata.source_id!r} is disabled")
        if self.adapter.metadata.source_id != self.source:
            raise AdapterConfigError(
                f"Adapter source_id {self.adapter.metadata.source_id!r} does not match "
                f"configured source {self.source!r}"
            )

        effective_base_url = (
            base_url if base_url is not None else self.adapter.metadata.base_url
        )
        if not effective_base_url:
            raise AdapterConfigError(
                f"Source {self.source!r} has no configured base_url. "
                "Set adapter.metadata.base_url or pass base_url explicitly."
            )
        parsed_url = urlsplit(effective_base_url)
        if (
            parsed_url.scheme not in ("http", "https")
            or not parsed_url.netloc
            or parsed_url.username is not None
            or parsed_url.password is not None
            or parsed_url.query
            or parsed_url.fragment
        ):
            raise ValueError(
                f"Invalid base_url {effective_base_url!r}: must be an http(s) URL "
                "with a host and without credentials, query, or fragment"
            )
        if not effective_base_url.endswith("/"):
            effective_base_url = f"{effective_base_url}/"
        self.base_url = effective_base_url

        effective_rps = (
            max_requests_per_second
            if max_requests_per_second is not None
            else self.adapter.metadata.max_requests_per_second
        )
        if effective_rps is not None and (
            not math.isfinite(effective_rps) or effective_rps <= 0
        ):
            raise ValueError("max_requests_per_second must be finite and > 0")

        self.max_stories = max_stories
        self.max_concurrency = max_concurrency
        self.timeout = httpx.Timeout(timeout)
        self.max_retries = max_retries
        self.base_backoff = base_backoff
        self.max_requests_per_second = effective_rps
        self.lease_seconds = lease_seconds
        self.lease_renew_interval = lease_renew_interval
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

    async def _request_response(
        self, client: httpx.AsyncClient, path: str, **kwargs: Any
    ) -> httpx.Response:
        """Fetch a relative or absolute URL with rate limiting, bounded retries, and backoff."""
        last_error: Exception | None = None

        for attempt in range(self.max_retries + 1):
            await self._wait_for_rate_limit()
            try:
                response = await client.get(path, **kwargs)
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
                raise NonRetryableError(f"HTTP {response.status_code} for {path}")

            return response

        if last_error is not None:
            raise last_error
        raise RuntimeError(f"Exhausted retries for {path}")

    async def _request_json(
        self, client: httpx.AsyncClient, path: str
    ) -> tuple[Any, str, datetime]:
        """Fetch a relative path and return ``(parsed_json, raw_text, observed_at)``."""
        response = await self._request_response(client, path)
        raw_text = response.text
        try:
            parsed = response.json()
        except (json.JSONDecodeError, ValueError) as exc:
            raise NonRetryableError(f"Invalid JSON for {path}: {exc}") from exc
        return parsed, raw_text, datetime.now(timezone.utc)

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
        """Fetch and validate candidate IDs through the configured SourceAdapter."""
        proxy = _RetryingClientProxy(self, client)
        return await self.adapter.discover_ids(proxy, max_items=self.max_stories)  # type: ignore[arg-type]

    @staticmethod
    def _classify_request_error(exc: Exception) -> str:
        if isinstance(exc, (DiscoveryError, RetrievalError)) and exc.__cause__ is not None:
            exc = exc.__cause__  # type: ignore[assignment]
        if isinstance(exc, (httpx.TimeoutException, httpx.NetworkError)):
            return "network_timeout"
        if isinstance(exc, httpx.HTTPStatusError):
            return "http_api"
        if isinstance(exc, InvalidSourceResponseError):
            return "invalid_response"
        if isinstance(exc, NormalizationError):
            return "validation"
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
        lease_token: int | None = None,
    ) -> None:
        async with semaphore:
            async with lock:
                summary.items_attempted += 1

            attempt_id = (
                self.storage.claim_checkpoint(run_id, item_id, lease_token=lease_token)
                if run_id is not None
                else str(uuid.uuid4())
            )

            try:
                existing_status = self.storage.get_item_status(self.source, item_id)
            except RunOwnershipError:
                raise
            except (SQLAlchemyError, StorageError) as exc:
                logger.error("Database error checking status for item %d: %s", item_id, exc)
                if run_id is not None:
                    self.storage.complete_checkpoint(
                        run_id,
                        item_id,
                        status="failed",
                        last_error_category="database",
                        last_error_summary=type(exc).__name__,
                        lease_token=lease_token,
                    )
                async with lock:
                    summary.request_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"]["database"] = (
                            run_stats["failure_categories"].get("database", 0) + 1
                        )
                return
            if existing_status in self.adapter.terminal_statuses:
                if run_id is not None:
                    self.storage.complete_checkpoint(
                        run_id, item_id, status="skipped", lease_token=lease_token
                    )
                async with lock:
                    summary.existing_skipped += 1
                return
            proxy = _RetryingClientProxy(self, client)
            try:
                ingested = await self.adapter.fetch_item(proxy, item_id)  # type: ignore[arg-type]
            except (InvalidSourceResponseError, NormalizationError) as exc:
                logger.error("Validation failed for item %d: %s", item_id, exc)
                category = self._classify_request_error(exc)
                if run_id is not None:
                    self.storage.complete_checkpoint(
                        run_id,
                        item_id,
                        status="failed",
                        last_error_category=category,
                        last_error_summary=type(exc).__name__,
                        lease_token=lease_token,
                    )
                async with lock:
                    if isinstance(exc, InvalidSourceResponseError) and "Invalid JSON" in str(exc):
                        summary.request_failures += 1
                    else:
                        summary.validation_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"][category] = (
                            run_stats["failure_categories"].get(category, 0) + 1
                        )
                return
            except (httpx.HTTPError, NonRetryableError, RetrievalError) as exc:
                logger.error("Request failed for item %d: %s", item_id, exc)
                category = self._classify_request_error(exc)
                if run_id is not None:
                    self.storage.complete_checkpoint(
                        run_id,
                        item_id,
                        status="failed",
                        last_error_category=category,
                        last_error_summary=type(exc).__name__,
                        lease_token=lease_token,
                    )
                async with lock:
                    summary.request_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"][category] = (
                            run_stats["failure_categories"].get(category, 0) + 1
                        )
                return

            # Enforce source identity and raw-payload hash integrity before persistence.
            if (
                ingested.source_id != self.source
                or ingested.item_id != item_id
                or ingested.raw_payload_hash != compute_raw_hash(ingested.raw_payload)
            ):
                logger.error(
                    "Ingestion integrity mismatch for (%s, %d): got (%s, %d)",
                    self.source,
                    item_id,
                    ingested.source_id,
                    ingested.item_id,
                )
                if run_id is not None:
                    self.storage.complete_checkpoint(
                        run_id,
                        item_id,
                        status="failed",
                        last_error_category="validation",
                        last_error_summary="SourceIdentityMismatch",
                        lease_token=lease_token,
                    )
                async with lock:
                    summary.validation_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"]["validation"] = (
                            run_stats["failure_categories"].get("validation", 0) + 1
                        )
                return

            try:
                if ingested.status == "temporarily_unavailable":
                    self.storage.record_observation(
                        source=self.source,
                        item_id=item_id,
                        raw_payload=ingested.raw_payload,
                        raw_payload_hash=ingested.raw_payload_hash,
                        content_hash=None,
                        status="temporarily_unavailable",
                        observed_at=ingested.observed_at,
                        attempt_id=attempt_id,
                        run_id=run_id,
                        lease_token=lease_token,
                    )
                    if run_id is not None:
                        self.storage.complete_checkpoint(
                            run_id,
                            item_id,
                            status="succeeded",
                            fetched=True,
                            lease_token=lease_token,
                        )
                    async with lock:
                        summary.unavailable_items += 1
                    return

                if ingested.status in self.adapter.terminal_statuses:
                    self.storage.record_observation(
                        source=self.source,
                        item_id=item_id,
                        raw_payload=ingested.raw_payload,
                        raw_payload_hash=ingested.raw_payload_hash,
                        content_hash=None,
                        status=ingested.status,
                        observed_at=ingested.observed_at,
                        attempt_id=attempt_id,
                        run_id=run_id,
                        lease_token=lease_token,
                    )
                    if run_id is not None:
                        self.storage.complete_checkpoint(
                            run_id,
                            item_id,
                            status="skipped",
                            fetched=True,
                            lease_token=lease_token,
                        )
                    async with lock:
                        summary.unavailable_items += 1
                    return

                result = self.storage.record_observation(
                    source=self.source,
                    item_id=item_id,
                    raw_payload=ingested.raw_payload,
                    raw_payload_hash=ingested.raw_payload_hash,
                    content_hash=ingested.content_hash,
                    status="collected",
                    observed_at=ingested.observed_at,
                    attempt_id=attempt_id,
                    run_id=run_id,
                    lease_token=lease_token,
                )
                if run_id is not None:
                    self.storage.complete_checkpoint(
                        run_id,
                        item_id,
                        status="succeeded",
                        fetched=True,
                        created_snapshot=result.created_snapshot,
                        unchanged=(not result.created_snapshot and not result.is_stale),
                        lease_token=lease_token,
                    )
            except RunOwnershipError:
                raise
            except (SQLAlchemyError, StorageError) as exc:
                # Preserve checkpoint as in_progress with its active_attempt_id
                # so recovery can safely replay or retry without losing state.
                logger.error("Database error persisting item %d: %s", item_id, exc)
                async with lock:
                    summary.request_failures += 1
                    if run_stats is not None:
                        run_stats["failure_categories"]["database"] = (
                            run_stats["failure_categories"].get("database", 0) + 1
                        )
                return
            async with lock:
                if result.created_snapshot:
                    summary.items_stored += 1
                else:
                    summary.existing_skipped += 1

    async def collect(self, *, resume_run_id: int | None = None) -> CollectionSummary:
        """Run a full Ask HN discovery and item collection cycle, or resume an interrupted run."""
        summary = CollectionSummary()
        semaphore = asyncio.Semaphore(self.max_concurrency)
        lock = asyncio.Lock()

        if resume_run_id is not None:
            existing_run = self.storage.get_run(resume_run_id)
            if existing_run is None:
                raise ValueError(f"Collection run {resume_run_id} does not exist")
            if existing_run["source"] != self.source:
                raise ValueError(
                    f"Collection run {resume_run_id} belongs to source "
                    f"{existing_run['source']!r}, expected {self.source!r}"
                )
            if existing_run["status"] != "running":
                raise ValueError(
                    f"Collection run {resume_run_id} has status "
                    f"{existing_run['status']!r} and cannot be resumed"
                )
            run_id = resume_run_id
            discovery_done = bool(existing_run.get("discovery_completed", False))
        else:
            run_id = self.storage.create_run(self.source)
            discovery_done = False

        owner_id = str(uuid.uuid4())
        lease_token = self.storage.acquire_run_lease(
            run_id, owner_id, lease_seconds=self.lease_seconds
        )

        run_stats: dict[str, Any] = {
            "discovery_failed": False,
            "failure_categories": {},
            "unexpected_error": None,
            "ownership_lost": False,
        }

        async def _lease_renewal_loop(work_task: asyncio.Task[CollectionSummary]) -> None:
            while True:
                await asyncio.sleep(self.lease_renew_interval)
                try:
                    self.storage.renew_run_lease(
                        run_id,
                        owner_id,
                        lease_token,
                        lease_seconds=self.lease_seconds,
                    )
                except RunOwnershipError as exc:
                    logger.error("Lost lease ownership for run %d: %s", run_id, exc)
                    run_stats["ownership_lost"] = True
                    work_task.cancel()
                    return

        async def _execute_work() -> CollectionSummary:
            if self._external_client is not None:
                return await self._run_with_client(
                    self._external_client,
                    semaphore,
                    lock,
                    summary,
                    run_id=run_id,
                    run_stats=run_stats,
                    resume=discovery_done,
                    lease_token=lease_token,
                )
            async with self._build_client() as client:
                return await self._run_with_client(
                    client,
                    semaphore,
                    lock,
                    summary,
                    run_id=run_id,
                    run_stats=run_stats,
                    resume=discovery_done,
                    lease_token=lease_token,
                )

        work_task = asyncio.create_task(_execute_work())
        renewal_task = asyncio.create_task(_lease_renewal_loop(work_task))

        try:
            return await work_task
        except asyncio.CancelledError:
            if run_stats["ownership_lost"]:
                raise RunOwnershipError(f"Lost lease ownership for run {run_id}")
            run_stats["unexpected_error"] = "cancelled: CancelledError"
            raise
        except RunOwnershipError:
            run_stats["ownership_lost"] = True
            raise
        except Exception as exc:
            run_stats["unexpected_error"] = f"unexpected: {type(exc).__name__}"
            raise
        finally:
            renewal_task.cancel()
            await asyncio.gather(renewal_task, return_exceptions=True)

            if not run_stats["ownership_lost"]:
                try:
                    run_level_failures = (
                        1
                        if (run_stats["unexpected_error"] is not None or run_stats["discovery_failed"])
                        else 0
                    )
                    min_failed = (
                        summary.request_failures
                        + summary.validation_failures
                        + (1 if run_stats["unexpected_error"] is not None else 0)
                    )
                    parts: list[str] = []
                    if run_stats["unexpected_error"]:
                        parts.append(run_stats["unexpected_error"])
                    for cat, count in sorted(run_stats["failure_categories"].items()):
                        parts.append(f"{cat}={count}")
                    error_summary = "; ".join(parts) if parts else None

                    self.storage.finalize_run_if_complete(
                        run_id,
                        lease_token=lease_token,
                        run_level_failures=run_level_failures,
                        min_failed_count=min_failed,
                        discovery_failed=run_stats["discovery_failed"],
                        unexpected_error=(run_stats["unexpected_error"] is not None),
                        error_summary=error_summary,
                    )
                except Exception as finalize_exc:
                    logger.exception(
                        "Failed to finalize collection run %d: %s",
                        run_id,
                        type(finalize_exc).__name__,
                    )
            try:
                self.storage.release_run_lease(run_id, lease_token)
            except Exception as release_exc:
                logger.exception(
                    "Failed to release lease for run %d: %s",
                    run_id,
                    type(release_exc).__name__,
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
        resume: bool = False,
        lease_token: int | None = None,
    ) -> CollectionSummary:
        if resume and run_id is not None:
            story_ids = self.storage.get_resumable_checkpoints(run_id)
            summary.ids_discovered = len(story_ids)
        else:
            try:
                story_ids = await self.discover_story_ids(client)
            except (httpx.HTTPError, NonRetryableError, DiscoveryError, InvalidSourceResponseError) as exc:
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
            if run_id is not None:
                self.storage.save_run_checkpoints(run_id, story_ids, lease_token=lease_token)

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
                    lease_token=lease_token,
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
