"""Add source_items, source_snapshots, and source_observations tables.

Note on raw_payload_hash provenance for migrated rows:
Legacy ``raw_items.raw_payload`` values may reflect stored text from earlier
runs rather than guaranteed raw HTTP wire bytes. The backfill computes
``sha256(raw_payload.encode("utf-8"))`` for consistency with the stored text.

Revision ID: 0002_incremental_snapshots
Revises: 0001_initial_raw_items
Create Date: 2026-12-18 21:00:00
"""

from __future__ import annotations

import json
import uuid
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from hn_collector.hashing import compute_hn_content_hash, compute_raw_hash

revision: str = "0002_incremental_snapshots"
down_revision: Union[str, Sequence[str], None] = "0001_initial_raw_items"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.create_table(
        "source_items",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source", sa.String(length=128), nullable=False),
        sa.Column("item_id", sa.BigInteger(), nullable=False),
        sa.Column("first_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_seen_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_changed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("latest_raw_payload_hash", sa.String(length=64), nullable=False),
        sa.Column("latest_content_hash", sa.String(length=64), nullable=True),
        sa.Column("latest_snapshot_id", sa.BigInteger(), nullable=True),
        sa.Column("current_status", sa.String(length=32), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("source", "item_id", name="uq_source_items_source_item_id"),
    )
    op.create_index("ix_source_items_current_status", "source_items", ["current_status"])

    op.create_table(
        "source_snapshots",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source_item_id", sa.BigInteger(), nullable=False),
        sa.Column("raw_payload", sa.Text(), nullable=False),
        sa.Column("raw_payload_hash", sa.String(length=64), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=False),
        sa.Column("captured_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["source_item_id"], ["source_items.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_source_snapshots_item_captured",
        "source_snapshots",
        ["source_item_id", "captured_at"],
    )

    op.create_foreign_key(
        "fk_source_items_latest_snapshot_id",
        "source_items",
        "source_snapshots",
        ["latest_snapshot_id"],
        ["id"],
        ondelete="RESTRICT",
    )

    op.create_table(
        "source_observations",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("source_item_id", sa.BigInteger(), nullable=False),
        sa.Column("snapshot_id", sa.BigInteger(), nullable=True),
        sa.Column("attempt_id", sa.String(length=36), nullable=False),
        sa.Column("observed_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("raw_payload_hash", sa.String(length=64), nullable=False),
        sa.Column("content_hash", sa.String(length=64), nullable=True),
        sa.Column("observed_status", sa.String(length=32), nullable=False),
        sa.Column("is_stale", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.Column("raw_payload", sa.Text(), nullable=True),
        sa.ForeignKeyConstraint(["source_item_id"], ["source_items.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["snapshot_id"], ["source_snapshots.id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("attempt_id", name="uq_source_observations_attempt_id"),
    )
    op.create_index(
        "ix_source_observations_item_observed",
        "source_observations",
        ["source_item_id", "observed_at"],
    )

    # Backfill from raw_items without modifying or dropping raw_items
    conn = op.get_bind()
    rows = conn.execute(
        sa.text(
            "SELECT source, item_id, raw_payload, fetched_at, status FROM raw_items ORDER BY id ASC"
        )
    ).fetchall()

    for source, item_id, raw_payload, fetched_at, status in rows:
        raw_hash = compute_raw_hash(raw_payload)
        content_hash = None
        if status == "collected":
            parsed = json.loads(raw_payload)
            content_hash = compute_hn_content_hash(parsed)

        item_pk = conn.execute(
            sa.text(
                """
                INSERT INTO source_items (
                    source, item_id, first_seen_at, last_seen_at, last_changed_at,
                    latest_raw_payload_hash, latest_content_hash, latest_snapshot_id, current_status
                ) VALUES (
                    :source, :item_id, :ts, :ts, :changed_at,
                    :raw_hash, :content_hash, NULL, :status
                )
                RETURNING id
                """
            ),
            {
                "source": source,
                "item_id": item_id,
                "ts": fetched_at,
                "changed_at": fetched_at if status == "collected" else None,
                "raw_hash": raw_hash,
                "content_hash": content_hash,
                "status": status,
            },
        ).scalar_one()

        snapshot_pk = None
        if status == "collected" and content_hash is not None:
            snapshot_pk = conn.execute(
                sa.text(
                    """
                    INSERT INTO source_snapshots (
                        source_item_id, raw_payload, raw_payload_hash, content_hash, captured_at
                    ) VALUES (
                        :item_pk, :raw_payload, :raw_hash, :content_hash, :ts
                    )
                    RETURNING id
                    """
                ),
                {
                    "item_pk": item_pk,
                    "raw_payload": raw_payload,
                    "raw_hash": raw_hash,
                    "content_hash": content_hash,
                    "ts": fetched_at,
                },
            ).scalar_one()

            conn.execute(
                sa.text(
                    "UPDATE source_items SET latest_snapshot_id = :snap_pk WHERE id = :item_pk"
                ),
                {"snap_pk": snapshot_pk, "item_pk": item_pk},
            )

        conn.execute(
            sa.text(
                """
                INSERT INTO source_observations (
                    source_item_id, snapshot_id, attempt_id, observed_at,
                    raw_payload_hash, content_hash, observed_status, is_stale, raw_payload
                ) VALUES (
                    :item_pk, :snap_pk, :attempt_id, :ts,
                    :raw_hash, :content_hash, :status, FALSE, NULL
                )
                """
            ),
            {
                "item_pk": item_pk,
                "snap_pk": snapshot_pk,
                "attempt_id": str(uuid.uuid4()),
                "ts": fetched_at,
                "raw_hash": raw_hash,
                "content_hash": content_hash,
                "status": status,
            },
        )


def downgrade() -> None:
    raise NotImplementedError(
        "0002_incremental_snapshots is irreversible to protect accumulated "
        "historical observations and snapshots."
    )
