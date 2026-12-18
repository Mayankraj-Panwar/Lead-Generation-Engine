"""SQLAlchemy 2.x database models and configuration helpers."""

from __future__ import annotations

import os
from datetime import datetime

from sqlalchemy import BigInteger, DateTime, Integer, String, Text, UniqueConstraint, create_engine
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
