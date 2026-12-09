# event-inbox-ledger

Zero-dependency Python 3.11+ reference implementation of three fail-closed patterns used across my data pipelines and release tooling.

- **Pain solved:** Edited or duplicate feed events silently overwrite history, floating-point sizing leaks risk past stop-loss budgets, and unverified file installs introduce silent regressions.
- **Outcome:** Every payload version is preserved with SHA-256 lineage in SQLite, position sizing rounds strictly downward with exact `Decimal` math, and release artifacts must match a sorted SHA-256 manifest before installation.

## Modules

1. **Append-only versioned SQLite inbox (`event_inbox/inbox.py`):** Tracks per-source cursors, canonicalises and hashes every payload with SHA-256, ignores duplicate deliveries, and appends a new immutable version whenever a record is edited.
2. **Deterministic risk-first sizing (`event_inbox/sizing.py`):** Locks maximum loss at the stop price first using exact `Decimal` arithmetic, rounds quantity strictly downward to the instrument step, and rejects stops on the wrong side of entry.
3. **Byte-exact SHA-256 release gate (`event_inbox/release_gate.py`):** Seals reviewed files into a sorted manifest and verifies every byte on disk before installation.

Zero external dependencies (Python standard library only).

## Run tests

```bash
python -B -m unittest discover -s tests -v
```

7 unit tests covering duplicate suppression, edit versioning (`v1 -> v2`), exact Decimal rounding, invalid stop rejection, manifest sealing, and 1-byte tamper detection.

## Interactive demo

Try these patterns live in the browser (12-stage data routine and live SHA-256 gate): [daniel-arnaut.pages.dev](https://daniel-arnaut.pages.dev/#routine)
