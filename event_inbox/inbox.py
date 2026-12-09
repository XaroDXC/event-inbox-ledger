"""Versioned, idempotent SQLite event inbox.

Every incoming message is hashed canonically (SHA-256):
- Duplicate delivery of the exact same payload is a no-op (returns existing version).
- An edited message for the same (source_id, external_id) appends a new version
  without overwriting prior versions, preserving a full audit trail.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def canonical_hash(payload: dict[str, Any]) -> str:
    """Return deterministic SHA-256 hex digest for a JSON-serializable dict."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class StoredVersion:
    source_id: str
    external_id: str
    version: int
    content_hash: str
    payload: dict[str, Any]
    received_at: str


@dataclass(frozen=True)
class IngestResult:
    status: str  # "created" | "updated" | "duplicate"
    record: StoredVersion


SCHEMA = """
CREATE TABLE IF NOT EXISTS event_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    content_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    received_at TEXT NOT NULL,
    UNIQUE(source_id, external_id, version)
);

CREATE INDEX IF NOT EXISTS idx_event_lookup
    ON event_versions(source_id, external_id, version DESC);

CREATE TABLE IF NOT EXISTS source_cursors (
    source_id TEXT PRIMARY KEY,
    cursor_value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


class EventInbox:
    """Append-only versioned inbox backed by SQLite."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._conn = sqlite3.connect(str(db_path))
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA)

    def close(self) -> None:
        self._conn.close()

    def __enter__(self) -> "EventInbox":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def ingest(
        self,
        source_id: str,
        external_id: str,
        payload: dict[str, Any],
        *,
        received_at: str | None = None,
    ) -> IngestResult:
        if not source_id.strip() or not external_id.strip():
            raise ValueError("source_id and external_id must be non-empty")

        digest = canonical_hash(payload)
        ts = received_at or datetime.now(timezone.utc).isoformat()
        raw_json = json.dumps(payload, sort_keys=True, ensure_ascii=False)

        with self._conn:
            latest = self._conn.execute(
                """
                SELECT version, content_hash, payload_json, received_at
                FROM event_versions
                WHERE source_id = ? AND external_id = ?
                ORDER BY version DESC
                LIMIT 1
                """,
                (source_id, external_id),
            ).fetchone()

            if latest is not None and latest["content_hash"] == digest:
                return IngestResult(
                    status="duplicate",
                    record=StoredVersion(
                        source_id=source_id,
                        external_id=external_id,
                        version=int(latest["version"]),
                        content_hash=str(latest["content_hash"]),
                        payload=json.loads(latest["payload_json"]),
                        received_at=str(latest["received_at"]),
                    ),
                )

            next_version = 1 if latest is None else int(latest["version"]) + 1
            self._conn.execute(
                """
                INSERT INTO event_versions
                    (source_id, external_id, version, content_hash, payload_json, received_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (source_id, external_id, next_version, digest, raw_json, ts),
            )

        status = "created" if next_version == 1 else "updated"
        return IngestResult(
            status=status,
            record=StoredVersion(
                source_id=source_id,
                external_id=external_id,
                version=next_version,
                content_hash=digest,
                payload=payload,
                received_at=ts,
            ),
        )

    def history(self, source_id: str, external_id: str) -> list[StoredVersion]:
        rows = self._conn.execute(
            """
            SELECT source_id, external_id, version, content_hash, payload_json, received_at
            FROM event_versions
            WHERE source_id = ? AND external_id = ?
            ORDER BY version ASC
            """,
            (source_id, external_id),
        ).fetchall()
        return [
            StoredVersion(
                source_id=str(r["source_id"]),
                external_id=str(r["external_id"]),
                version=int(r["version"]),
                content_hash=str(r["content_hash"]),
                payload=json.loads(r["payload_json"]),
                received_at=str(r["received_at"]),
            )
            for r in rows
        ]

    def set_cursor(self, source_id: str, cursor_value: str) -> None:
        ts = datetime.now(timezone.utc).isoformat()
        with self._conn:
            self._conn.execute(
                """
                INSERT INTO source_cursors (source_id, cursor_value, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(source_id) DO UPDATE SET
                    cursor_value = excluded.cursor_value,
                    updated_at = excluded.updated_at
                """,
                (source_id, cursor_value, ts),
            )

    def get_cursor(self, source_id: str) -> str | None:
        row = self._conn.execute(
            "SELECT cursor_value FROM source_cursors WHERE source_id = ?",
            (source_id,),
        ).fetchone()
        return str(row["cursor_value"]) if row else None
