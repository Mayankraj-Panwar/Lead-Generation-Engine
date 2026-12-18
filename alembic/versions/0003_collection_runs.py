"""Add collection_runs table and nullable run_id FK on source_observations.

Revision ID: 0003_collection_runs
Revises: 0002_incremental_snapshots
Create Date: 2026-12-18 21:35:00
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = "0003_collection_runs"
down_revision: Union[str, Sequence[str], None] = "0002_incremental_snapshots"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "collection_runs",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source", sa.String(length=128), nullable=False),
        sa.Column("started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("discovered_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("attempted_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("fetched_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("new_snapshots_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("unchanged_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("skipped_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_summary", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_collection_runs_source_started",
        "collection_runs",
        ["source", "started_at"],
    )
    op.create_index("ix_collection_runs_status", "collection_runs", ["status"])

    op.add_column(
        "source_observations",
        sa.Column("run_id", sa.BigInteger(), nullable=True),
    )
    op.create_foreign_key(
        "fk_source_observations_run_id",
        "source_observations",
        "collection_runs",
        ["run_id"],
        ["id"],
        ondelete="RESTRICT",
    )


def downgrade() -> None:
    op.drop_constraint(
        "fk_source_observations_run_id",
        "source_observations",
        type_="foreignkey",
    )
    op.drop_column("source_observations", "run_id")
    op.drop_index("ix_collection_runs_status", table_name="collection_runs")
    op.drop_index("ix_collection_runs_source_started", table_name="collection_runs")
    op.drop_table("collection_runs")
