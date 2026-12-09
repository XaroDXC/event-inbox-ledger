# event-inbox-ledger

A small, self-contained Python 3.11+ sample showing three patterns I use across data pipelines and release tooling:

1. **Append-only versioned SQLite inbox (`event_inbox/inbox.py`)**: tracks per-source cursors, hashes every payload canonically with SHA-256, ignores duplicate deliveries, and appends a new version whenever a record is edited so earlier versions remain auditable.
2. **Deterministic risk-first sizing (`event_inbox/sizing.py`)**: fixes maximum loss at the stop price first using exact `Decimal` arithmetic, rounds quantity strictly downward to the instrument step, and rejects stops on the wrong side of entry.
3. **SHA-256 release gate (`event_inbox/release_gate.py`)**: seals reviewed files into a sorted manifest and verifies every byte on disk before installation.

Zero external dependencies (Python standard library only).

## Run tests

```bash
python -B -m unittest discover -s tests -v
```
