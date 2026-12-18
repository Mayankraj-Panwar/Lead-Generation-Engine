"""PostgreSQL persistence layer using SQLAlchemy 2.x."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from hn_collector.db import (
    CollectionRunRecord,
    SourceItemRecord,
    SourceObservationRecord,
    SourceSnapshotRecord,
    create_db_engine,
)
from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash


PERMITTED_RUN_TERMINAL_STATUSES = frozenset({"completed", "completed_with_errors", "failed"})


class StorageError(RuntimeError):
    """Base error for storage operations."""


class DatabaseUnavailableError(StorageError):
    """Raised when PostgreSQL is unreachable or misconfigured."""


@dataclass(frozen=True)
class ObservationResult:
    """Outcome of recording a single source observation."""

    created_snapshot: bool
    is_stale: bool
    idempotent_replay: bool
    snapshot_id: int | None


class PostgresStorage:
    """Stores source items, immutable snapshots, and observations in PostgreSQL."""

    def __init__(
        self,
        database_url: str | None = None,
        *,
        engine: Engine | None = None,
    ) -> None:
        self._owns_engine = engine is None
        self.engine = engine if engine is not None else create_db_engine(database_url)
        self._session_factory = sessionmaker(bind=self.engine, expire_on_commit=False)

    def verify_connection(self) -> None:
        """Verify that PostgreSQL is reachable; raise DatabaseUnavailableError otherwise."""
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
        except SQLAlchemyError as exc:
            raise DatabaseUnavailableError(
                "Unable to connect to PostgreSQL. Ensure the PostgreSQL service is "
                "running, the database exists, and DATABASE_URL is configured correctly."
            ) from exc

    def get_item_status(self, source: str, item_id: int) -> str | None:
        """Return ``current_status`` for ``(source, item_id)``, or None if absent."""
        with self._session_factory() as session:
            stmt = select(SourceItemRecord.current_status).where(
                SourceItemRecord.source == source,
                SourceItemRecord.item_id == item_id,
            )
            return session.scalar(stmt)

    def has_item(self, source: str, item_id: int) -> bool:
        """Return True if ``(source, item_id)`` is already tracked."""
        return self.get_item_status(source, item_id) is not None

    def create_run(
        self,
        source: str,
        started_at: datetime | None = None,
    ) -> int:
        """Create a new collection run in ``running`` status and return its ID."""
        ts = started_at or datetime.now(timezone.utc)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        with self._session_factory() as session, session.begin():
            run = CollectionRunRecord(
                source=source,
                started_at=ts,
                status="running",
            )
            session.add(run)
            session.flush()
            return run.id

    def finalize_run(
        self,
        run_id: int,
        *,
        status: str,
        completed_at: datetime | None = None,
        discovered_count: int = 0,
        attempted_count: int = 0,
        fetched_count: int = 0,
        new_snapshots_count: int = 0,
        unchanged_count: int = 0,
        skipped_count: int = 0,
        failed_count: int = 0,
        error_summary: str | None = None,
    ) -> bool:
        """Idempotently finalize a ``running`` collection run.

        Returns ``True`` if the run was transitioned from ``running``, or ``False``
        if it was already finalized.
        """
        if status not in PERMITTED_RUN_TERMINAL_STATUSES:
            raise ValueError(
                f"Invalid terminal run status {status!r}; expected one of "
                f"{sorted(PERMITTED_RUN_TERMINAL_STATUSES)}"
            )
        counters = {
            "discovered_count": discovered_count,
            "attempted_count": attempted_count,
            "fetched_count": fetched_count,
            "new_snapshots_count": new_snapshots_count,
            "unchanged_count": unchanged_count,
            "skipped_count": skipped_count,
            "failed_count": failed_count,
        }
        for name, val in counters.items():
            if isinstance(val, bool) or not isinstance(val, int):
                raise ValueError(f"{name} must be an integer, got {type(val).__name__}")
            if val < 0:
                raise ValueError(f"{name} must be >= 0, got {val}")
        if attempted_count > discovered_count:
            raise ValueError(
                f"attempted_count ({attempted_count}) cannot exceed discovered_count ({discovered_count})"
            )
        if fetched_count > attempted_count:
            raise ValueError(
                f"fetched_count ({fetched_count}) cannot exceed attempted_count ({attempted_count})"
            )
        if new_snapshots_count + unchanged_count > fetched_count:
            raise ValueError(
                f"new_snapshots_count ({new_snapshots_count}) + unchanged_count ({unchanged_count}) "
                f"cannot exceed fetched_count ({fetched_count})"
            )
        if skipped_count > attempted_count:
            raise ValueError(
                f"skipped_count ({skipped_count}) cannot exceed attempted_count ({attempted_count})"
            )
        if completed_at is not None and not isinstance(completed_at, datetime):
            raise ValueError("completed_at must be a datetime instance")

        ts = completed_at or datetime.now(timezone.utc)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        with self._session_factory() as session, session.begin():
            run = session.scalar(
                select(CollectionRunRecord)
                .where(CollectionRunRecord.id == run_id)
                .with_for_update()
            )
            if run is None or run.status != "running":
                return False
            run.completed_at = ts
            run.status = status
            run.discovered_count = discovered_count
            run.attempted_count = attempted_count
            run.fetched_count = fetched_count
            run.new_snapshots_count = new_snapshots_count
            run.unchanged_count = unchanged_count
            run.skipped_count = skipped_count
            run.failed_count = failed_count
            run.error_summary = error_summary
            return True

    def get_run(self, run_id: int) -> dict[str, Any] | None:
        """Fetch a collection run record by ID."""
        with self._session_factory() as session:
            run = session.scalar(
                select(CollectionRunRecord).where(CollectionRunRecord.id == run_id)
            )
            if run is None:
                return None
            return {
                "id": run.id,
                "source": run.source,
                "started_at": run.started_at,
                "completed_at": run.completed_at,
                "status": run.status,
                "discovered_count": run.discovered_count,
                "attempted_count": run.attempted_count,
                "fetched_count": run.fetched_count,
                "new_snapshots_count": run.new_snapshots_count,
                "unchanged_count": run.unchanged_count,
                "skipped_count": run.skipped_count,
                "failed_count": run.failed_count,
                "error_summary": run.error_summary,
            }

    def record_observation(
        self,
        *,
        source: str,
        item_id: int,
        raw_payload: str,
        raw_payload_hash: str,
        content_hash: str | None,
        status: str,
        observed_at: datetime,
        attempt_id: str | None = None,
        run_id: int | None = None,
    ) -> ObservationResult:
        """Atomically record an observation, updating current state and snapshots."""
        if status == "collected" and not content_hash:
            raise ValueError("content_hash is required when status is 'collected'")
        if status in ("deleted", "dead", "temporarily_unavailable") and content_hash is not None:
            raise ValueError(f"content_hash must be None when status is '{status}'")

        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        attempt_key = attempt_id or str(uuid.uuid4())
        dialect_name = self.engine.dialect.name

        with self._session_factory() as session, session.begin():
            existing_obs = session.scalar(
                select(SourceObservationRecord).where(
                    SourceObservationRecord.attempt_id == attempt_key
                )
            )
            if existing_obs is not None:
                return self._replay_result(existing_obs)

            item_values = {
                "source": source,
                "item_id": item_id,
                "first_seen_at": observed_at,
                "last_seen_at": observed_at,
                "last_changed_at": None,
                "latest_raw_payload_hash": raw_payload_hash,
                "latest_content_hash": None,
                "latest_snapshot_id": None,
                "current_status": status,
            }
            if dialect_name == "postgresql":
                item_stmt = (
                    postgresql.insert(SourceItemRecord)
                    .values(**item_values)
                    .on_conflict_do_nothing(constraint="uq_source_items_source_item_id")
                    .returning(SourceItemRecord.id)
                )
            else:
                item_stmt = (
                    sqlite.insert(SourceItemRecord)
                    .values(**item_values)
                    .on_conflict_do_nothing(index_elements=["source", "item_id"])
                    .returning(SourceItemRecord.id)
                )
            item_insert_res = session.execute(item_stmt)
            newly_created = item_insert_res.scalar_one_or_none() is not None

            item = session.scalar(
                select(SourceItemRecord)
                .where(
                    SourceItemRecord.source == source,
                    SourceItemRecord.item_id == item_id,
                )
                .with_for_update()
            )
            if item is None:
                raise StorageError(f"Failed to lock source_items row for ({source}, {item_id})")

            # Re-check idempotency after acquiring row lock
            existing_obs_after_lock = session.scalar(
                select(SourceObservationRecord).where(
                    SourceObservationRecord.attempt_id == attempt_key
                )
            )
            if existing_obs_after_lock is not None:
                return self._replay_result(existing_obs_after_lock)

            last_seen = (
                item.last_seen_at.replace(tzinfo=timezone.utc)
                if item.last_seen_at.tzinfo is None
                else item.last_seen_at
            )
            if not newly_created and observed_at <= last_seen:
                obs_values = {
                    "source_item_id": item.id,
                    "snapshot_id": None,
                    "run_id": run_id,
                    "attempt_id": attempt_key,
                    "observed_at": observed_at,
                    "raw_payload_hash": raw_payload_hash,
                    "content_hash": content_hash,
                    "observed_status": status,
                    "is_stale": True,
                    "raw_payload": raw_payload,
                }
                if not self._insert_observation_idempotent(session, dialect_name, obs_values):
                    session.rollback()
                    existing_obs = self._fetch_observation_by_attempt(attempt_key)
                    if existing_obs is not None:
                        return self._replay_result(existing_obs)
                    return ObservationResult(
                        created_snapshot=False,
                        is_stale=False,
                        idempotent_replay=True,
                        snapshot_id=None,
                    )
                return ObservationResult(
                    created_snapshot=False,
                    is_stale=True,
                    idempotent_replay=False,
                    snapshot_id=None,
                )

            created_snapshot = False
            snapshot_id: int | None = None

            if status == "collected":
                if item.latest_content_hash is None or item.latest_content_hash != content_hash:
                    snapshot = SourceSnapshotRecord(
                        source_item_id=item.id,
                        raw_payload=raw_payload,
                        raw_payload_hash=raw_payload_hash,
                        content_hash=content_hash,
                        captured_at=observed_at,
                    )
                    session.add(snapshot)
                    session.flush()
                    snapshot_id = snapshot.id
                    item.latest_snapshot_id = snapshot.id
                    item.latest_content_hash = content_hash
                    item.last_changed_at = observed_at
                    created_snapshot = True
                else:
                    snapshot_id = item.latest_snapshot_id

            item.last_seen_at = observed_at
            item.latest_raw_payload_hash = raw_payload_hash
            item.current_status = status

            obs_values = {
                "source_item_id": item.id,
                "snapshot_id": snapshot_id,
                "run_id": run_id,
                "attempt_id": attempt_key,
                "observed_at": observed_at,
                "raw_payload_hash": raw_payload_hash,
                "content_hash": content_hash,
                "observed_status": status,
                "is_stale": False,
                "raw_payload": None,
            }
            if not self._insert_observation_idempotent(session, dialect_name, obs_values):
                session.rollback()
                existing_obs = self._fetch_observation_by_attempt(attempt_key)
                if existing_obs is not None:
                    return self._replay_result(existing_obs)
                return ObservationResult(
                    created_snapshot=False,
                    is_stale=False,
                    idempotent_replay=True,
                    snapshot_id=None,
                )

            return ObservationResult(
                created_snapshot=created_snapshot,
                is_stale=False,
                idempotent_replay=False,
                snapshot_id=snapshot_id,
            )

    @staticmethod
    def _replay_result(existing_obs: SourceObservationRecord) -> ObservationResult:
        """Build an idempotent replay result from the original observation record."""
        return ObservationResult(
            created_snapshot=False,
            is_stale=existing_obs.is_stale,
            idempotent_replay=True,
            snapshot_id=existing_obs.snapshot_id,
        )

    def _fetch_observation_by_attempt(self, attempt_key: str) -> SourceObservationRecord | None:
        with self._session_factory() as session:
            return session.scalar(
                select(SourceObservationRecord).where(
                    SourceObservationRecord.attempt_id == attempt_key
                )
            )

    @staticmethod
    def _insert_observation_idempotent(
        session: Any,
        dialect_name: str,
        obs_values: dict[str, Any],
    ) -> bool:
        """Insert observation row; return False only on duplicate attempt_id conflict."""
        if dialect_name == "postgresql":
            stmt = (
                postgresql.insert(SourceObservationRecord)
                .values(**obs_values)
                .on_conflict_do_nothing(constraint="uq_source_observations_attempt_id")
                .returning(SourceObservationRecord.id)
            )
        else:
            stmt = (
                sqlite.insert(SourceObservationRecord)
                .values(**obs_values)
                .on_conflict_do_nothing(index_elements=["attempt_id"])
                .returning(SourceObservationRecord.id)
            )
        res = session.execute(stmt)
        return res.scalar_one_or_none() is not None

    def save_item(
        self,
        source: str,
        item_id: int,
        raw_payload: str,
        status: str,
        fetched_at: datetime | None = None,
        content_hash: str | None = None,
    ) -> bool:
        """Convenience wrapper around ``record_observation`` with consistent hashing."""
        ts = fetched_at or datetime.now(timezone.utc)
        raw_hash = compute_raw_hash(raw_payload)
        resolved_content_hash = content_hash
        if status == "collected" and resolved_content_hash is None:
            parsed = json.loads(raw_payload)
            if not isinstance(parsed, dict):
                raise ValueError("raw_payload must be a JSON object when status is 'collected'")
            resolved_content_hash = compute_hn_content_hash(parsed)
        result = self.record_observation(
            source=source,
            item_id=item_id,
            raw_payload=raw_payload,
            raw_payload_hash=raw_hash,
            content_hash=resolved_content_hash,
            status=status,
            observed_at=ts,
        )
        return not result.idempotent_replay and not result.is_stale

    def get_item(self, source: str, item_id: int) -> dict[str, Any] | None:
        """Fetch a source item and its latest snapshot payload (if any)."""
        with self._session_factory() as session:
            item = session.scalar(
                select(SourceItemRecord).where(
                    SourceItemRecord.source == source,
                    SourceItemRecord.item_id == item_id,
                )
            )
            if item is None:
                return None
            raw_payload: str | None = None
            if item.latest_snapshot_id is not None:
                raw_payload = session.scalar(
                    select(SourceSnapshotRecord.raw_payload).where(
                        SourceSnapshotRecord.id == item.latest_snapshot_id
                    )
                )
            return {
                "id": item.id,
                "source": item.source,
                "item_id": item.item_id,
                "first_seen_at": item.first_seen_at,
                "last_seen_at": item.last_seen_at,
                "last_changed_at": item.last_changed_at,
                "latest_raw_payload_hash": item.latest_raw_payload_hash,
                "latest_content_hash": item.latest_content_hash,
                "latest_snapshot_id": item.latest_snapshot_id,
                "status": item.current_status,
                "current_status": item.current_status,
                "raw_payload": raw_payload,
                "fetched_at": item.last_seen_at,
            }

    def count_items(self, source: str | None = None) -> int:
        """Return total tracked source items, optionally filtered by source."""
        with self._session_factory() as session:
            stmt = select(func.count()).select_from(SourceItemRecord)
            if source is not None:
                stmt = stmt.where(SourceItemRecord.source == source)
            return int(session.scalar(stmt) or 0)

    def count_snapshots(self, source: str, item_id: int) -> int:
        """Return total snapshots for ``(source, item_id)``."""
        with self._session_factory() as session:
            stmt = (
                select(func.count())
                .select_from(SourceSnapshotRecord)
                .join(SourceItemRecord, SourceSnapshotRecord.source_item_id == SourceItemRecord.id)
                .where(
                    SourceItemRecord.source == source,
                    SourceItemRecord.item_id == item_id,
                )
            )
            return int(session.scalar(stmt) or 0)

    def count_observations(self, source: str, item_id: int) -> int:
        """Return total observations for ``(source, item_id)``."""
        with self._session_factory() as session:
            stmt = (
                select(func.count())
                .select_from(SourceObservationRecord)
                .join(
                    SourceItemRecord,
                    SourceObservationRecord.source_item_id == SourceItemRecord.id,
                )
                .where(
                    SourceItemRecord.source == source,
                    SourceItemRecord.item_id == item_id,
                )
            )
            return int(session.scalar(stmt) or 0)

    def close(self) -> None:
        """Dispose the SQLAlchemy engine if owned by this instance."""
        if self._owns_engine:
            self.engine.dispose()

    def __enter__(self) -> PostgresStorage:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()
