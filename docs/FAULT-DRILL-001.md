# Fault-Injection Drill 001: Commit-Before-ACK Crash, Payload Conflict, and SQLITE_BUSY Contention

- **Type:** Fault-injection & idempotency verification drill (deterministic test harness, **not** a production incident)
- **Target:** `event_inbox/inbox.py` (`EventInbox.ingest`, `EventInbox.ingest_with_cursor`)
- **Test module:** `tests/test_event_inbox.py` (`TestFaultDrills`)

## Failure Modes Verified

1. **Crash after SQLite commit, before upstream ACK (`test_crash_before_ack_replay_on_file_db`):**
   - **Injected fault:** `after_commit_hook` raises `RuntimeError` immediately after SQLite `COMMIT` succeeds on a file-backed database.
   - **Recovery check:** Close the first connection, open a brand-new `EventInbox` on the same file, replay the identical delivery with `idempotency_key="dlv-301"`.
   - **Expected & observed:** Replay returns `status="duplicate"`, `version=1`, cursor stays at `"offset-301"`, and history holds exactly 1 row (no double-write).

2. **Reused idempotency key with mutated payload (`test_idempotency_key_duplicate_and_payload_conflict`):**
   - **Injected fault:** Deliver `"dlv-9001"` with `stop=62500`, then deliver the same `"dlv-9001"` again with mutated `stop=61000`.
   - **Expected & observed:** Returns `status="conflict"` with `conflicting_hash != record.content_hash`, leaves `v1` (`stop=62500`) untouched, and only appends `v2` when a new `idempotency_key="dlv-9002"` arrives.

3. **Concurrent write-lock contention (`test_sqlite_busy_retry_recovers_after_contending_writer_releases` & `test_sqlite_busy_exhausted_fails_closed`):**
   - **Injected fault:** A second independent SQLite connection holds `BEGIN IMMEDIATE` on the same file database.
   - **Expected & observed:** When the lock clears within the retry budget, the writer recovers cleanly with `status="created"`. When the lock does not clear, the writer fails closed with `sqlite3.OperationalError` and commits zero partial rows.

## Reproduce Locally (Zero Dependencies)

```bash
python -B -m unittest tests.test_event_inbox.TestFaultDrills -v
```
