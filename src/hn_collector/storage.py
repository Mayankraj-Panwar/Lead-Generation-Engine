"""PostgreSQL persistence layer using SQLAlchemy 2.x."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from sqlalchemy import func, select, text, update
from sqlalchemy.engine import Engine
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from hn_collector.db import RawItemRecord, create_db_engine


class StorageError(RuntimeError):
    """Base error for storage operations."""


class DatabaseUnavailableError(StorageError):
    """Raised when PostgreSQL is unreachable or misconfigured."""


class PostgresStorage:
    """Stores raw API payloads in PostgreSQL with explicit deduplication.

    Deduplication is enforced via ``UNIQUE(source, item_id)``. Permanent records
    (``collected``, ``deleted``, ``dead``) are never overwritten. Records with
    status ``temporarily_unavailable`` can be upgraded on a subsequent run.
    """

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
        """Return the stored status for ``(source, item_id)``, or None if absent."""
        with self._session_factory() as session:
            stmt = select(RawItemRecord.status).where(
                RawItemRecord.source == source,
                RawItemRecord.item_id == item_id,
            )
            return session.scalar(stmt)

    def has_item(self, source: str, item_id: int) -> bool:
        """Return True if ``(source, item_id)`` is already stored."""
        return self.get_item_status(source, item_id) is not None

    def save_item(
        self,
        source: str,
        item_id: int,
        raw_payload: str,
        status: str,
        fetched_at: datetime | None = None,
    ) -> bool:
        """Insert a raw item, or upgrade a ``temporarily_unavailable`` record.

        Returns ``True`` if a row was inserted or upgraded, or ``False`` if an
        existing permanent record was skipped.
        """
        timestamp = fetched_at or datetime.now(timezone.utc)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)

        with self._session_factory() as session, session.begin():
            record = RawItemRecord(
                source=source,
                item_id=item_id,
                raw_payload=raw_payload,
                fetched_at=timestamp,
                status=status,
            )
            try:
                with session.begin_nested():
                    session.add(record)
                    session.flush()
                return True
            except IntegrityError:
                if status == "temporarily_unavailable":
                    return False
                stmt = (
                    update(RawItemRecord)
                    .where(
                        RawItemRecord.source == source,
                        RawItemRecord.item_id == item_id,
                        RawItemRecord.status == "temporarily_unavailable",
                    )
                    .values(
                        raw_payload=raw_payload,
                        fetched_at=timestamp,
                        status=status,
                    )
                )
                result = session.execute(stmt)
                return (result.rowcount or 0) > 0

    def get_item(self, source: str, item_id: int) -> dict[str, Any] | None:
        """Fetch a stored item record by ``(source, item_id)``."""
        with self._session_factory() as session:
            stmt = select(RawItemRecord).where(
                RawItemRecord.source == source,
                RawItemRecord.item_id == item_id,
            )
            row = session.scalar(stmt)
            if row is None:
                return None
            return {
                "id": row.id,
                "source": row.source,
                "item_id": row.item_id,
                "raw_payload": row.raw_payload,
                "fetched_at": row.fetched_at,
                "status": row.status,
            }

    def count_items(self, source: str | None = None) -> int:
        """Return total stored rows, optionally filtered by source."""
        with self._session_factory() as session:
            stmt = select(func.count()).select_from(RawItemRecord)
            if source is not None:
                stmt = stmt.where(RawItemRecord.source == source)
            return int(session.scalar(stmt) or 0)

    def close(self) -> None:
        """Dispose the SQLAlchemy engine if owned by this instance."""
        if self._owns_engine:
            self.engine.dispose()

    def __enter__(self) -> PostgresStorage:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()
