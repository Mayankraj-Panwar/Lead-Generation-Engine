"""Add created_snapshot, discovery_completed, and run lease columns.

Revision ID: 0005_recovery_hardening
Revises: 0004_collection_run_items
Create Date: 2026-12-18 22:30:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0005_recovery_hardening"
down_revision: Union[str, Sequence[str], None] = "0004_collection_run_items"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.add_column(
        "source_observations",
        sa.Column("created_snapshot", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "collection_runs",
        sa.Column("discovery_completed", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "collection_runs",
        sa.Column("lease_owner", sa.String(length=128), nullable=True),
    )
    op.add_column(
        "collection_runs",
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "collection_runs",
        sa.Column("lease_token", sa.Integer(), nullable=False, server_default="0"),
    )


def downgrade() -> None:
    op.drop_column("collection_runs", "lease_token")
    op.drop_column("collection_runs", "lease_expires_at")
    op.drop_column("collection_runs", "lease_owner")
    op.drop_column("collection_runs", "discovery_completed")
    op.drop_column("source_observations", "created_snapshot")
