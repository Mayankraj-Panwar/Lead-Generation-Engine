"""PostgreSQL persistence layer using SQLAlchemy 2.x."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import func, select, text
from sqlalchemy.dialects import postgresql, sqlite
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from hn_collector.db import (
    CollectionRunItemRecord,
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


class RunOwnershipError(StorageError):
    """Raised when a run lease cannot be acquired or fencing token is stale."""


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
                "discovery_completed": run.discovery_completed,
                "lease_owner": run.lease_owner,
                "lease_expires_at": run.lease_expires_at,
                "lease_token": run.lease_token,
            }

    def acquire_run_lease(
        self,
        run_id: int,
        owner_id: str,
        *,
        lease_seconds: float = 60.0,
    ) -> int:
        """Acquire or renew an exclusive lease on a ``running`` collection run."""
        now = datetime.now(timezone.utc)
        expires_at = now + timedelta(seconds=lease_seconds)
        with self._session_factory() as session, session.begin():
            run = session.scalar(
                select(CollectionRunRecord)
                .where(CollectionRunRecord.id == run_id)
                .with_for_update()
            )
            if run is None:
                raise StorageError(f"Collection run {run_id} does not exist")
            if run.status != "running":
                raise RunOwnershipError(
                    f"Collection run {run_id} has status {run.status!r} and cannot be leased"
                )
            current_exp = run.lease_expires_at
            if current_exp is not None and current_exp.tzinfo is None:
                current_exp = current_exp.replace(tzinfo=timezone.utc)
            if (
                run.lease_owner is not None
                and run.lease_owner != owner_id
                and current_exp is not None
                and current_exp > now
            ):
                raise RunOwnershipError(
                    f"Collection run {run_id} is currently owned by {run.lease_owner!r}"
                )
            run.lease_token += 1
            run.lease_owner = owner_id
            run.lease_expires_at = expires_at
            return run.lease_token

    def renew_run_lease(
        self,
        run_id: int,
        owner_id: str,
        lease_token: int,
        *,
        lease_seconds: float = 60.0,
    ) -> None:
        """Extend an active lease while preserving ``lease_token`` and ``lease_owner``."""
        with self._session_factory() as session, session.begin():
            run = self._verify_run_lease(session, run_id, lease_token)
            if run.lease_owner != owner_id:
                raise RunOwnershipError(
                    f"Collection run {run_id} is owned by {run.lease_owner!r}, not {owner_id!r}"
                )
            now = self._db_now(session)
            run.lease_expires_at = now + timedelta(seconds=lease_seconds)

    def release_run_lease(self, run_id: int, lease_token: int) -> bool:
        """Release the lease if ``lease_token`` still matches the current owner."""
        with self._session_factory() as session, session.begin():
            run = session.scalar(
                select(CollectionRunRecord)
                .where(CollectionRunRecord.id == run_id)
                .with_for_update()
            )
            if run is None or run.lease_token != lease_token:
                return False
            run.lease_owner = None
            run.lease_expires_at = None
            return True

    def _db_now(self, session: Any) -> datetime:
        """Return current UTC timestamp from PostgreSQL (or local UTC on SQLite)."""
        if self.engine.dialect.name == "postgresql":
            now = session.scalar(select(func.now()))
            if now is not None:
                return now.replace(tzinfo=timezone.utc) if now.tzinfo is None else now
        return datetime.now(timezone.utc)

    def _verify_run_lease(
        self,
        session: Any,
        run_id: int,
        lease_token: int,
    ) -> CollectionRunRecord:
        """Verify run exists, is running, matches lease_token, and is unexpired."""
        now = self._db_now(session)
        run = session.scalar(
            select(CollectionRunRecord)
            .where(CollectionRunRecord.id == run_id)
            .with_for_update()
        )
        if run is None:
            raise StorageError(f"Collection run {run_id} does not exist")
        if run.status != "running":
            raise RunOwnershipError(
                f"Collection run {run_id} has status {run.status!r} and is not running"
            )
        if run.lease_token != lease_token:
            raise RunOwnershipError(
                f"Stale or invalid lease_token {lease_token} for run_id={run_id}"
            )
        exp = run.lease_expires_at
        if exp is not None and exp.tzinfo is None:
            exp = exp.replace(tzinfo=timezone.utc)
        if exp is None or exp <= now:
            raise RunOwnershipError(
                f"Lease expired for run_id={run_id} (lease_token={lease_token})"
            )
        return run

    def has_unfinished_checkpoints(self, run_id: int) -> bool:
        """Return True if any checkpoint for ``run_id`` is ``pending`` or ``in_progress``."""
        with self._session_factory() as session:
            row = session.scalar(
                select(CollectionRunItemRecord.id)
                .where(
                    CollectionRunItemRecord.run_id == run_id,
                    CollectionRunItemRecord.status.in_(("pending", "in_progress")),
                )
                .limit(1)
            )
            return row is not None

    def save_run_checkpoints(
        self,
        run_id: int,
        item_ids: list[int],
        *,
        lease_token: int,
    ) -> int:
        """Atomically persist unique discovered item IDs and mark discovery completed."""
        unique_ids = list(dict.fromkeys(item_ids))
        dialect_name = self.engine.dialect.name
        inserted = 0
        with self._session_factory() as session, session.begin():
            run = self._verify_run_lease(session, run_id, lease_token)
            if run.discovery_completed:
                raise StorageError(f"Discovery already completed for run_id={run_id}")
            now = self._db_now(session)
            for item_id in unique_ids:
                values = {
                    "run_id": run_id,
                    "item_id": item_id,
                    "status": "pending",
                    "attempt_count": 0,
                    "active_attempt_id": None,
                    "fetched": False,
                    "created_snapshot": False,
                    "unchanged": False,
                    "last_error_category": None,
                    "last_error_summary": None,
                    "created_at": now,
                    "updated_at": now,
                }
                if dialect_name == "postgresql":
                    stmt = (
                        postgresql.insert(CollectionRunItemRecord)
                        .values(**values)
                        .on_conflict_do_nothing(constraint="uq_collection_run_items_run_item")
                        .returning(CollectionRunItemRecord.id)
                    )
                else:
                    stmt = (
                        sqlite.insert(CollectionRunItemRecord)
                        .values(**values)
                        .on_conflict_do_nothing(index_elements=["run_id", "item_id"])
                        .returning(CollectionRunItemRecord.id)
                    )
                res = session.execute(stmt)
                if res.scalar_one_or_none() is not None:
                    inserted += 1

            run.discovered_count = len(unique_ids)
            run.discovery_completed = True
        return inserted

    def get_resumable_checkpoints(self, run_id: int) -> list[int]:
        """Return item IDs in ``pending`` or ``in_progress`` status, ordered by id."""
        with self._session_factory() as session:
            stmt = (
                select(CollectionRunItemRecord.item_id)
                .where(
                    CollectionRunItemRecord.run_id == run_id,
                    CollectionRunItemRecord.status.in_(("pending", "in_progress")),
                )
                .order_by(CollectionRunItemRecord.id.asc())
            )
            return [int(row) for row in session.scalars(stmt).all()]

    def claim_checkpoint(
        self,
        run_id: int,
        item_id: int,
        *,
        lease_token: int | None = None,
    ) -> str:
        """Mark checkpoint ``in_progress``, increment ``attempt_count``, and return ``active_attempt_id``.

        Only ``pending`` or ``in_progress`` checkpoints may be claimed.
        """
        now = datetime.now(timezone.utc)
        with self._session_factory() as session, session.begin():
            if lease_token is not None:
                run = self._verify_run_lease(session, run_id, lease_token)
            else:
                run = session.scalar(
                    select(CollectionRunRecord)
                    .where(CollectionRunRecord.id == run_id)
                    .with_for_update()
                )
            if lease_token is not None:
                run = session.scalar(
                    select(CollectionRunRecord)
                    .where(CollectionRunRecord.id == run_id)
                    .with_for_update()
                )
                if run is None or run.lease_token != lease_token:
                    raise RunOwnershipError(
                        f"Stale or invalid lease_token {lease_token} for run_id={run_id}"
                    )
            cp = session.scalar(
                select(CollectionRunItemRecord)
                .where(
                    CollectionRunItemRecord.run_id == run_id,
                    CollectionRunItemRecord.item_id == item_id,
                )
                .with_for_update()
            )
            if cp is None:
                raise StorageError(f"Checkpoint not found for run_id={run_id}, item_id={item_id}")
            if cp.status not in ("pending", "in_progress"):
                raise StorageError(
                    f"Cannot claim terminal checkpoint (status={cp.status!r}) for "
                    f"run_id={run_id}, item_id={item_id}"
                )
            cp.status = "in_progress"
            cp.attempt_count += 1
            if cp.active_attempt_id is None:
                cp.active_attempt_id = str(uuid.uuid4())
            cp.updated_at = now
            return cp.active_attempt_id

    def complete_checkpoint(
        self,
        run_id: int,
        item_id: int,
        *,
        status: str,
        fetched: bool = False,
        created_snapshot: bool = False,
        unchanged: bool = False,
        last_error_category: str | None = None,
        last_error_summary: str | None = None,
        lease_token: int | None = None,
    ) -> None:
        """Persist terminal checkpoint outcome for an ``in_progress`` run item."""
        if status not in ("succeeded", "skipped", "failed"):
            raise ValueError(f"Invalid terminal checkpoint status: {status!r}")
        if created_snapshot and unchanged:
            raise ValueError("Checkpoint cannot have both created_snapshot=True and unchanged=True")
        if status != "succeeded" and (created_snapshot or unchanged):
            raise ValueError(
                f"Checkpoint with status={status!r} cannot have created_snapshot=True or unchanged=True"
            )
        now = datetime.now(timezone.utc)
        with self._session_factory() as session, session.begin():
            if lease_token is not None:
                run = self._verify_run_lease(session, run_id, lease_token)
            else:
                run = session.scalar(
                    select(CollectionRunRecord)
                    .where(CollectionRunRecord.id == run_id)
                    .with_for_update()
                )
            if lease_token is not None:
                run = session.scalar(
                    select(CollectionRunRecord)
                    .where(CollectionRunRecord.id == run_id)
                    .with_for_update()
                )
                if run is None or run.lease_token != lease_token:
                    raise RunOwnershipError(
                        f"Stale or invalid lease_token {lease_token} for run_id={run_id}"
                    )
            cp = session.scalar(
                select(CollectionRunItemRecord)
                .where(
                    CollectionRunItemRecord.run_id == run_id,
                    CollectionRunItemRecord.item_id == item_id,
                )
                .with_for_update()
            )
            if cp is None:
                raise StorageError(f"Checkpoint not found for run_id={run_id}, item_id={item_id}")
            if cp.status != "in_progress":
                raise StorageError(
                    f"Cannot complete checkpoint in status {cp.status!r} (expected 'in_progress') "
                    f"for run_id={run_id}, item_id={item_id}"
                )
            cp.status = status
            cp.fetched = fetched
            cp.created_snapshot = created_snapshot
            cp.unchanged = unchanged
            cp.last_error_category = last_error_category
            cp.last_error_summary = last_error_summary
            cp.updated_at = now

    def get_checkpoint(self, run_id: int, item_id: int) -> dict[str, Any] | None:
        """Fetch a single checkpoint record."""
        with self._session_factory() as session:
            cp = session.scalar(
                select(CollectionRunItemRecord).where(
                    CollectionRunItemRecord.run_id == run_id,
                    CollectionRunItemRecord.item_id == item_id,
                )
            )
            if cp is None:
                return None
            return {
                "id": cp.id,
                "run_id": cp.run_id,
                "item_id": cp.item_id,
                "status": cp.status,
                "attempt_count": cp.attempt_count,
                "active_attempt_id": cp.active_attempt_id,
                "fetched": cp.fetched,
                "created_snapshot": cp.created_snapshot,
                "unchanged": cp.unchanged,
                "last_error_category": cp.last_error_category,
                "last_error_summary": cp.last_error_summary,
                "created_at": cp.created_at,
                "updated_at": cp.updated_at,
            }

    def compute_run_counters(self, run_id: int) -> dict[str, int]:
        """Recalculate run counters from durable ``collection_run_items`` rows."""
        with self._session_factory() as session:
            rows = session.scalars(
                select(CollectionRunItemRecord).where(
                    CollectionRunItemRecord.run_id == run_id
                )
            ).all()
            discovered_count = len(rows)
            attempted_count = sum(1 for r in rows if r.attempt_count > 0)
            fetched_count = sum(1 for r in rows if r.fetched)
            new_snapshots_count = sum(1 for r in rows if r.created_snapshot)
            unchanged_count = sum(1 for r in rows if r.unchanged)
            skipped_count = sum(1 for r in rows if r.status == "skipped")
            failed_count = sum(1 for r in rows if r.status == "failed")
            return {
                "discovered_count": discovered_count,
                "attempted_count": attempted_count,
                "fetched_count": fetched_count,
                "new_snapshots_count": new_snapshots_count,
                "unchanged_count": unchanged_count,
                "skipped_count": skipped_count,
                "failed_count": failed_count,
            }

    def finalize_run_if_complete(
        self,
        run_id: int,
        *,
        lease_token: int,
        run_level_failures: int = 0,
        min_failed_count: int = 0,
        discovery_failed: bool = False,
        unexpected_error: bool = False,
        error_summary: str | None = None,
    ) -> bool:
        """Atomically verify no unfinished checkpoints exist and finalize the run.

        Returns ``True`` if finalized, or ``False`` if ``pending``/``in_progress``
        checkpoints remain.
        """
        with self._session_factory() as session, session.begin():
            run = self._verify_run_lease(session, run_id, lease_token)
            unfinished = session.scalar(
                select(CollectionRunItemRecord.id)
                .where(
                    CollectionRunItemRecord.run_id == run_id,
                    CollectionRunItemRecord.status.in_(("pending", "in_progress")),
                )
                .limit(1)
            )
            if unfinished is not None:
                return False

            rows = session.scalars(
                select(CollectionRunItemRecord).where(
                    CollectionRunItemRecord.run_id == run_id
                )
            ).all()
            discovered_count = len(rows)
            attempted_count = sum(1 for r in rows if r.attempt_count > 0)
            fetched_count = sum(1 for r in rows if r.fetched)
            new_snapshots_count = sum(1 for r in rows if r.created_snapshot)
            unchanged_count = sum(1 for r in rows if r.unchanged)
            skipped_count = sum(1 for r in rows if r.status == "skipped")
            item_failed_count = sum(1 for r in rows if r.status == "failed")

            failed_count = max(item_failed_count + run_level_failures, min_failed_count)
            if unexpected_error or discovery_failed:
                final_status = "failed"
            elif failed_count > 0:
                final_status = "completed_with_errors"
            else:
                final_status = "completed"

            run.completed_at = self._db_now(session)
            run.status = final_status
            run.discovered_count = discovered_count
            run.attempted_count = attempted_count
            run.fetched_count = fetched_count
            run.new_snapshots_count = new_snapshots_count
            run.unchanged_count = unchanged_count
            run.skipped_count = skipped_count
            run.failed_count = failed_count
            run.error_summary = error_summary
            return True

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
        lease_token: int | None = None,
    ) -> ObservationResult:
        """Atomically record an observation, updating current state and snapshots."""
        if run_id is not None and lease_token is None:
            raise ValueError("lease_token is required when run_id is provided")
        if status == "collected" and not content_hash:
            raise ValueError("content_hash is required when status is 'collected'")
        if status in ("deleted", "dead", "temporarily_unavailable") and content_hash is not None:
            raise ValueError(f"content_hash must be None when status is '{status}'")

        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)
        attempt_key = attempt_id or str(uuid.uuid4())
        dialect_name = self.engine.dialect.name

        with self._session_factory() as session, session.begin():
            if run_id is not None:
                assert lease_token is not None
                self._verify_run_lease(session, run_id, lease_token)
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
                    "created_snapshot": False,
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
                "created_snapshot": created_snapshot,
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
            created_snapshot=existing_obs.created_snapshot,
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
