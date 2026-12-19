"""Add collection_run_items table for durable per-item checkpoints.

Revision ID: 0004_collection_run_items
Revises: 0003_collection_runs
Create Date: 2026-12-18 22:05:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0004_collection_run_items"
down_revision: Union[str, Sequence[str], None] = "0003_collection_runs"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "collection_run_items",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("run_id", sa.BigInteger(), nullable=False),
        sa.Column("item_id", sa.BigInteger(), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("active_attempt_id", sa.String(length=36), nullable=True),
        sa.Column("fetched", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("created_snapshot", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("unchanged", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("last_error_category", sa.String(length=64), nullable=True),
        sa.Column("last_error_summary", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["run_id"], ["collection_runs.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("run_id", "item_id", name="uq_collection_run_items_run_item"),
    )
    op.create_index(
        "ix_collection_run_items_run_status",
        "collection_run_items",
        ["run_id", "status"],
    )


def downgrade() -> None:
    op.drop_index("ix_collection_run_items_run_status", table_name="collection_run_items")
    op.drop_table("collection_run_items")
