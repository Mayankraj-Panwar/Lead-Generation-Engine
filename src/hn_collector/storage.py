"""PostgreSQL persistence layer using SQLAlchemy 2.x."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from hn_collector.db import (
    SourceItemRecord,
    SourceObservationRecord,
    SourceSnapshotRecord,
    create_db_engine,
)
from hn_collector.hashing import compute_raw_hash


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
    ) -> ObservationResult:
        """Atomically record an observation, updating current state and snapshots."""
        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        attempt_key = attempt_id or str(uuid.uuid4())

        with self._session_factory() as session, session.begin():
            existing_obs = session.scalar(
                select(SourceObservationRecord.id).where(
                    SourceObservationRecord.attempt_id == attempt_key
                )
            )
            if existing_obs is not None:
                return ObservationResult(
                    created_snapshot=False,
                    is_stale=False,
                    idempotent_replay=True,
                    snapshot_id=None,
                )

            newly_created = False
            try:
                with session.begin_nested():
                    new_item = SourceItemRecord(
                        source=source,
                        item_id=item_id,
                        first_seen_at=observed_at,
                        last_seen_at=observed_at,
                        last_changed_at=None,
                        latest_raw_payload_hash=raw_payload_hash,
                        latest_content_hash=None,
                        latest_snapshot_id=None,
                        current_status=status,
                    )
                    session.add(new_item)
                    session.flush()
                    newly_created = True
            except IntegrityError:
                newly_created = False

            item = session.scalar(
                select(SourceItemRecord)
                .where(
                    SourceItemRecord.source == source,
                    SourceItemRecord.item_id == item_id,
                )
                .with_for_update()
            )
            assert item is not None

            # Re-check idempotency after acquiring row lock
            existing_obs_after_lock = session.scalar(
                select(SourceObservationRecord.id).where(
                    SourceObservationRecord.attempt_id == attempt_key
                )
            )
            if existing_obs_after_lock is not None:
                return ObservationResult(
                    created_snapshot=False,
                    is_stale=False,
                    idempotent_replay=True,
                    snapshot_id=None,
                )

            last_seen = (
                item.last_seen_at.replace(tzinfo=timezone.utc)
                if item.last_seen_at.tzinfo is None
                else item.last_seen_at
            )
            if not newly_created and observed_at <= last_seen:
                obs = SourceObservationRecord(
                    source_item_id=item.id,
                    snapshot_id=None,
                    attempt_id=attempt_key,
                    observed_at=observed_at,
                    raw_payload_hash=raw_payload_hash,
                    content_hash=content_hash,
                    observed_status=status,
                    is_stale=True,
                    raw_payload=raw_payload,
                )
                session.add(obs)
                return ObservationResult(
                    created_snapshot=False,
                    is_stale=True,
                    idempotent_replay=False,
                    snapshot_id=None,
                )

            created_snapshot = False
            snapshot_id: int | None = None

            if status == "collected":
                assert content_hash is not None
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

            obs = SourceObservationRecord(
                source_item_id=item.id,
                snapshot_id=snapshot_id,
                attempt_id=attempt_key,
                observed_at=observed_at,
                raw_payload_hash=raw_payload_hash,
                content_hash=content_hash,
                observed_status=status,
                is_stale=False,
                raw_payload=None,
            )
            session.add(obs)

            return ObservationResult(
                created_snapshot=created_snapshot,
                is_stale=False,
                idempotent_replay=False,
                snapshot_id=snapshot_id,
            )

    def save_item(
        self,
        source: str,
        item_id: int,
        raw_payload: str,
        status: str,
        fetched_at: datetime | None = None,
    ) -> bool:
        """Convenience wrapper around ``record_observation`` for simple callers."""
        ts = fetched_at or datetime.now(timezone.utc)
        raw_hash = compute_raw_hash(raw_payload)
        content_hash = raw_hash if status == "collected" else None
        result = self.record_observation(
            source=source,
            item_id=item_id,
            raw_payload=raw_payload,
            raw_payload_hash=raw_hash,
            content_hash=content_hash,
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
