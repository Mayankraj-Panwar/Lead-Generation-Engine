"""SQLite persistence layer for raw Hacker News API responses."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class SQLiteStorage:
    """Stores raw API payloads in SQLite with explicit deduplication.

    Deduplication is enforced via a ``UNIQUE(source, item_id)`` constraint.
    Repeated runs use ``INSERT OR IGNORE`` so existing records are never
    silently overwritten.
    """

    def __init__(self, db_path: str | Path = "hn_collector.db") -> None:
        self.db_path = Path(db_path)
        self._conn = sqlite3.connect(self.db_path)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._conn:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS raw_items (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT NOT NULL,
                    item_id INTEGER NOT NULL,
                    raw_payload TEXT NOT NULL,
                    fetched_at TEXT NOT NULL,
                    status TEXT NOT NULL,
                    UNIQUE(source, item_id)
                )
                """
            )

    def get_item_status(self, source: str, item_id: int) -> str | None:
        """Return the stored status for ``(source, item_id)``, or None if absent."""
        row = self._conn.execute(
            "SELECT status FROM raw_items WHERE source = ? AND item_id = ? LIMIT 1",
            (source, item_id),
        ).fetchone()
        return str(row["status"]) if row is not None else None

    def has_item(self, source: str, item_id: int) -> bool:
        """Return True if ``(source, item_id)`` is already stored."""
        return self.get_item_status(source, item_id) is not None

    def save_item(
        self,
        source: str,
        item_id: int,
        raw_payload: str,
        status: str,
        fetched_at: str | None = None,
    ) -> bool:
        """Insert a raw item, or upgrade a ``temporarily_unavailable`` record.

        Records with status ``collected``, ``deleted``, or ``dead`` are never
        overwritten. Returns ``True`` if a row was inserted or upgraded, or
        ``False`` if an existing permanent record was skipped.
        """
        timestamp = fetched_at or datetime.now(timezone.utc).isoformat()
        with self._conn:
            cursor = self._conn.execute(
                """
                INSERT OR IGNORE INTO raw_items (
                    source, item_id, raw_payload, fetched_at, status
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (source, item_id, raw_payload, timestamp, status),
            )
            if cursor.rowcount > 0:
                return True

            if status != "temporarily_unavailable":
                update_cursor = self._conn.execute(
                    """
                    UPDATE raw_items
                    SET raw_payload = ?, fetched_at = ?, status = ?
                    WHERE source = ? AND item_id = ? AND status = 'temporarily_unavailable'
                    """,
                    (raw_payload, timestamp, status, source, item_id),
                )
                return update_cursor.rowcount > 0
            return False

    def get_item(self, source: str, item_id: int) -> dict[str, Any] | None:
        """Fetch a stored item record by ``(source, item_id)``."""
        row = self._conn.execute(
            """
            SELECT source, item_id, raw_payload, fetched_at, status
            FROM raw_items
            WHERE source = ? AND item_id = ?
            """,
            (source, item_id),
        ).fetchone()
        return dict(row) if row is not None else None

    def count_items(self, source: str | None = None) -> int:
        """Return total stored rows, optionally filtered by source."""
        if source is None:
            row = self._conn.execute("SELECT COUNT(*) FROM raw_items").fetchone()
        else:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM raw_items WHERE source = ?",
                (source,),
            ).fetchone()
        return int(row[0])

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()

    def __enter__(self) -> SQLiteStorage:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()
