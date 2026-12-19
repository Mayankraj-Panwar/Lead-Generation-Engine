"""SQLAlchemy 2.x database models and configuration helpers."""

from __future__ import annotations

import os
from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    create_engine,
)
from sqlalchemy.engine import Engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class DatabaseConfigError(ValueError):
    """Raised when PostgreSQL configuration is missing or invalid."""


class Base(DeclarativeBase):
    """Declarative base for SQLAlchemy models."""


class RawItemRecord(Base):
    """Persistent raw API payload record."""

    __tablename__ = "raw_items"
    __table_args__ = (
        UniqueConstraint("source", "item_id", name="uq_raw_items_source_item_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(128), nullable=False)
    item_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    raw_payload: Mapped[str] = mapped_column(Text, nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


class CollectionRunRecord(Base):
    """Persistent operational record for a single collector execution."""

    __tablename__ = "collection_runs"
    __table_args__ = (
        Index("ix_collection_runs_source_started", "source", "started_at"),
        Index("ix_collection_runs_status", "status"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer(), "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    source: Mapped[str] = mapped_column(String(128), nullable=False)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    discovered_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    attempted_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    fetched_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    new_snapshots_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    unchanged_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    skipped_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    discovery_completed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    lease_token: Mapped[int] = mapped_column(Integer, nullable=False, default=0)


class CollectionRunItemRecord(Base):
    """Durable per-item checkpoint within a collection run."""

    __tablename__ = "collection_run_items"
    __table_args__ = (
        UniqueConstraint("run_id", "item_id", name="uq_collection_run_items_run_item"),
        Index("ix_collection_run_items_run_status", "run_id", "status"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer(), "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    run_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("collection_runs.id", ondelete="RESTRICT"),
        nullable=False,
    )
    item_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    active_attempt_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    fetched: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_snapshot: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    unchanged: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    last_error_category: Mapped[str | None] = mapped_column(String(64), nullable=True)
    last_error_summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SourceItemRecord(Base):
    """Current state and lifecycle metadata for a unique (source, item_id)."""

    __tablename__ = "source_items"
    __table_args__ = (
        UniqueConstraint("source", "item_id", name="uq_source_items_source_item_id"),
        Index("ix_source_items_current_status", "current_status"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer(), "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    source: Mapped[str] = mapped_column(String(128), nullable=False)
    item_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_changed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    latest_raw_payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    latest_content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    latest_snapshot_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey(
            "source_snapshots.id",
            ondelete="RESTRICT",
            use_alter=True,
            name="fk_source_items_latest_snapshot_id",
        ),
        nullable=True,
    )
    current_status: Mapped[str] = mapped_column(String(32), nullable=False)


class SourceSnapshotRecord(Base):
    """Immutable full API response snapshot stored on first capture or content change."""

    __tablename__ = "source_snapshots"
    __table_args__ = (
        Index("ix_source_snapshots_item_captured", "source_item_id", "captured_at"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer(), "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    source_item_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("source_items.id", ondelete="RESTRICT"),
        nullable=False,
    )
    raw_payload: Mapped[str] = mapped_column(Text, nullable=False)
    raw_payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class SourceObservationRecord(Base):
    """Append-only log of every fetch observation."""

    __tablename__ = "source_observations"
    __table_args__ = (
        UniqueConstraint("attempt_id", name="uq_source_observations_attempt_id"),
        Index("ix_source_observations_item_observed", "source_item_id", "observed_at"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer(), "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    source_item_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("source_items.id", ondelete="RESTRICT"),
        nullable=False,
    )
    snapshot_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("source_snapshots.id", ondelete="RESTRICT"),
        nullable=True,
    )
    run_id: Mapped[int | None] = mapped_column(
        BigInteger,
        ForeignKey("collection_runs.id", ondelete="RESTRICT"),
        nullable=True,
    )
    attempt_id: Mapped[str] = mapped_column(String(36), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    raw_payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    observed_status: Mapped[str] = mapped_column(String(32), nullable=False)
    is_stale: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_snapshot: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    raw_payload: Mapped[str | None] = mapped_column(Text, nullable=True)


def get_database_url(database_url: str | None = None) -> str:
    """Resolve the PostgreSQL connection URL from argument or DATABASE_URL."""
    url = (database_url or os.environ.get("DATABASE_URL") or "").strip()
    if not url:
        raise DatabaseConfigError(
            "DATABASE_URL is not set. Set the DATABASE_URL environment variable "
            "(for example: postgresql+psycopg://postgres:password@localhost:5432/lead_gen) "
            "or pass --database-url."
        )
    return url


def create_db_engine(database_url: str | None = None) -> Engine:
    """Create a SQLAlchemy Engine with pre-ping enabled."""
    url = get_database_url(database_url)
    return create_engine(url, pool_pre_ping=True)
