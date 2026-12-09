"""Versioned, idempotent SQLite event inbox with explicit conflict detection.

Every incoming payload is hashed canonically (SHA-256):
- Duplicate delivery of the exact same payload is a no-op (returns existing version).
- Reusing an idempotency_key with a different payload returns status="conflict"
  and preserves the original stored row untouched.
- A new edit for the same (source_id, external_id) appends a new version without
  overwriting prior versions, preserving a full audit trail.
- Write transactions use explicit BEGIN IMMEDIATE with bounded SQLITE_BUSY retries
  to avoid deferred-transaction lock upgrades deadlocking under concurrent writers.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable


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
    idempotency_key: str | None = None


@dataclass(frozen=True)
class IngestResult:
    status: str  # "created" | "updated" | "duplicate" | "conflict"
    record: StoredVersion
    conflicting_hash: str | None = None


SCHEMA = """
CREATE TABLE IF NOT EXISTS event_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id TEXT NOT NULL,
    external_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    content_hash TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    received_at TEXT NOT NULL,
    idempotency_key TEXT,
    UNIQUE(source_id, external_id, version)
);

CREATE INDEX IF NOT EXISTS idx_event_lookup
    ON event_versions(source_id, external_id, version DESC);

CREATE UNIQUE INDEX IF NOT EXISTS idx_event_idempotency
    ON event_versions(source_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS source_cursors (
    source_id TEXT PRIMARY KEY,
    cursor_value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


def _is_busy_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return "locked" in msg or "busy" in msg


def _row_to_version(row: sqlite3.Row) -> StoredVersion:
    return StoredVersion(
        source_id=str(row["source_id"]),
        external_id=str(row["external_id"]),
        version=int(row["version"]),
        content_hash=str(row["content_hash"]),
        payload=json.loads(row["payload_json"]),
        received_at=str(row["received_at"]),
        idempotency_key=row["idempotency_key"],
    )


class EventInbox:
    """Append-only versioned inbox backed by SQLite (WAL + BEGIN IMMEDIATE)."""

    def __init__(
        self,
        db_path: str | Path = ":memory:",
        *,
        busy_timeout_ms: int = 2000,
        max_busy_retries: int = 4,
        retry_backoff_s: float = 0.02,
    ) -> None:
        self._is_memory = str(db_path) == ":memory:"
        self._max_busy_retries = max(0, int(max_busy_retries))
        self._retry_backoff_s = max(0.0, float(retry_backoff_s))
        self._conn = sqlite3.connect(
            str(db_path),
            timeout=max(0.05, busy_timeout_ms / 1000.0),
            isolation_level=None,
        )
        try:
            self._conn.row_factory = sqlite3.Row
            self._conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
            if not self._is_memory:
                self._conn.execute("PRAGMA journal_mode = WAL")
                self._conn.execute("PRAGMA synchronous = NORMAL")
            self._init_schema()
        except BaseException:
            self._conn.close()
            raise

    def _init_schema(self) -> None:
        tables = {
            str(r["name"])
            for r in self._conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        if {"event_versions", "source_cursors"}.issubset(tables):
            cols = {
                str(r["name"])
                for r in self._conn.execute("PRAGMA table_info(event_versions)").fetchall()
            }
            if "idempotency_key" in cols:
                return

        def _apply() -> None:
            for stmt in SCHEMA.strip().split(";"):
                sql = stmt.strip()
                if sql:
                    self._conn.execute(sql)
            cols = {
                str(r["name"])
                for r in self._conn.execute("PRAGMA table_info(event_versions)").fetchall()
            }
            if "idempotency_key" not in cols:
                self._conn.execute("ALTER TABLE event_versions ADD COLUMN idempotency_key TEXT")
                self._conn.execute(
                    """
                    CREATE UNIQUE INDEX IF NOT EXISTS idx_event_idempotency
                        ON event_versions(source_id, idempotency_key)
                        WHERE idempotency_key IS NOT NULL
                    """
                )

        self._run_immediate(_apply)

    def _run_immediate(self, fn: Callable[[], Any]) -> Any:
        attempt = 0
        while True:
            started = False
            try:
                self._conn.execute("BEGIN IMMEDIATE")
                started = True
                result = fn()
                self._conn.execute("COMMIT")
                return result
            except sqlite3.OperationalError as exc:
                if started and self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                if not _is_busy_error(exc) or attempt >= self._max_busy_retries:
                    raise
                attempt += 1
                time.sleep(self._retry_backoff_s * attempt)
            except BaseException:
                if started and self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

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
        idempotency_key: str | None = None,
    ) -> IngestResult:
        return self.ingest_with_cursor(
            source_id,
            external_id,
            payload,
            cursor_value=None,
            received_at=received_at,
            idempotency_key=idempotency_key,
        )

    def ingest_with_cursor(
        self,
        source_id: str,
        external_id: str,
        payload: dict[str, Any],
        *,
        cursor_value: str | None = None,
        received_at: str | None = None,
        idempotency_key: str | None = None,
        after_commit_hook: Callable[[IngestResult], None] | None = None,
    ) -> IngestResult:
        if not source_id.strip() or not external_id.strip():
            raise ValueError("source_id and external_id must be non-empty")
        if idempotency_key is not None and not idempotency_key.strip():
            raise ValueError("idempotency_key must be non-empty when provided")

        digest = canonical_hash(payload)
        ts = received_at or datetime.now(timezone.utc).isoformat()
        raw_json = json.dumps(payload, sort_keys=True, ensure_ascii=False)

        def _tx() -> IngestResult:
            if idempotency_key is not None:
                by_key = self._conn.execute(
                    """
                    SELECT source_id, external_id, version, content_hash,
                           payload_json, received_at, idempotency_key
                    FROM event_versions
                    WHERE source_id = ? AND idempotency_key = ?
                    LIMIT 1
                    """,
                    (source_id, idempotency_key),
                ).fetchone()
                if by_key is not None:
                    existing = _row_to_version(by_key)
                    if existing.content_hash == digest and existing.external_id == external_id:
                        return IngestResult(status="duplicate", record=existing)
                    return IngestResult(
                        status="conflict",
                        record=existing,
                        conflicting_hash=digest,
                    )

            latest = self._conn.execute(
                """
                SELECT source_id, external_id, version, content_hash,
                       payload_json, received_at, idempotency_key
                FROM event_versions
                WHERE source_id = ? AND external_id = ?
                ORDER BY version DESC
                LIMIT 1
                """,
                (source_id, external_id),
            ).fetchone()

            if latest is not None and latest["content_hash"] == digest:
                return IngestResult(status="duplicate", record=_row_to_version(latest))

            next_version = 1 if latest is None else int(latest["version"]) + 1
            self._conn.execute(
                """
                INSERT INTO event_versions
                    (source_id, external_id, version, content_hash,
                     payload_json, received_at, idempotency_key)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (source_id, external_id, next_version, digest, raw_json, ts, idempotency_key),
            )
            if cursor_value is not None:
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
                    idempotency_key=idempotency_key,
                ),
            )

        result: IngestResult = self._run_immediate(_tx)
        if after_commit_hook is not None:
            after_commit_hook(result)
        return result

    def history(self, source_id: str, external_id: str) -> list[StoredVersion]:
        rows = self._conn.execute(
            """
            SELECT source_id, external_id, version, content_hash,
                   payload_json, received_at, idempotency_key
            FROM event_versions
            WHERE source_id = ? AND external_id = ?
            ORDER BY version ASC
            """,
            (source_id, external_id),
        ).fetchall()
        return [_row_to_version(r) for r in rows]

    def set_cursor(self, source_id: str, cursor_value: str) -> None:
        ts = datetime.now(timezone.utc).isoformat()

        def _tx() -> None:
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

        self._run_immediate(_tx)

    def get_cursor(self, source_id: str) -> str | None:
        row = self._conn.execute(
            "SELECT cursor_value FROM source_cursors WHERE source_id = ?",
            (source_id,),
        ).fetchone()
        return str(row["cursor_value"]) if row else None
