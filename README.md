# event-inbox-ledger

[![CI](https://github.com/XaroDXC/event-inbox-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/XaroDXC/event-inbox-ledger/actions/workflows/ci.yml)

Zero-dependency Python 3.11+ reference implementation of three fail-closed patterns used across my data pipelines and release tooling.

- **Pain solved:** Duplicate or edited feed events silently overwrite history, crash-before-ACK retries double-apply state, floating-point sizing leaks risk past stop-loss budgets, and unverified file installs cause silent regressions.
- **Outcome:** Every payload version is preserved with SHA-256 lineage in WAL SQLite (`BEGIN IMMEDIATE`), reused idempotency keys with mutated payloads fail closed as `conflict`, position sizing floors strictly downward with exact `Decimal` math, and release files must match a sorted SHA-256 manifest before installation.

> **Interview note:** Pick any module or test in this repository on an interview call. I can explain the transaction boundary, break a failure mode, and fix it live without AI tools.

## Modules

1. **Append-only versioned SQLite inbox (`event_inbox/inbox.py`):** Tracks per-source cursors atomically with ingestion (`ingest_with_cursor`), hashes canonical JSON payloads with SHA-256, suppresses exact duplicates, flags mutated retries on the same `idempotency_key` as `conflict` without overwriting, and handles concurrent writers via WAL + `BEGIN IMMEDIATE` + bounded `SQLITE_BUSY` retries.
2. **Deterministic risk-first sizing (`event_inbox/sizing.py`):** Locks maximum loss at the stop price first using exact `Decimal` arithmetic (`ROUND_DOWN`), floors units to the instrument step, and rejects stops on the wrong side of entry.
3. **Byte-exact SHA-256 release gate (`event_inbox/release_gate.py`):** Seals reviewed files into a sorted manifest and verifies every byte on disk before installation.

## Architecture & Verification Docs

- [ADR-001: SQLite WAL, BEGIN IMMEDIATE, Idempotency Conflicts & Guarantee Boundaries](docs/ADR-001.md)
- [Fault-Injection Drill 001: Commit-Before-ACK Crash, Payload Conflict & SQLITE_BUSY Contention](docs/FAULT-DRILL-001.md)

## Run Tests (Python 3.11+, Zero External Dependencies)

```bash
python -B -m unittest discover -s tests -v
```

14 tests covering duplicate suppression, edit versioning (`v1 -> v2`), `idempotency_key` conflict preservation, commit-before-ACK crash replay on file SQLite, `SQLITE_BUSY` lock contention, a 384-case `Decimal` sizing invariant grid, and 1-byte tamper detection.

## Interactive Demo

Walk through the 12-stage data routine and SHA-256 gate in the browser: [daniel-arnaut.pages.dev/#routine](https://daniel-arnaut.pages.dev/#routine)
