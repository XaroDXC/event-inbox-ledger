import sqlite3
import tempfile
import threading
import time
import unittest
from decimal import Decimal
from pathlib import Path

from event_inbox import EventInbox, seal_manifest, size_position, verify_manifest


class TestEventInbox(unittest.TestCase):
    def test_ingest_create_duplicate_and_edit_history(self) -> None:
        with EventInbox(":memory:") as inbox:
            r1 = inbox.ingest("src_a", "msg_101", {"pair": "ETHUSDT", "entry": 1677, "targets": [1748]})
            self.assertEqual(r1.status, "created")
            self.assertEqual(r1.record.version, 1)

            # Re-delivering identical payload with different key order is still a duplicate.
            r_dup = inbox.ingest("src_a", "msg_101", {"targets": [1748], "entry": 1677, "pair": "ETHUSDT"})
            self.assertEqual(r_dup.status, "duplicate")
            self.assertEqual(r_dup.record.version, 1)
            self.assertEqual(r_dup.record.content_hash, r1.record.content_hash)

            # Editing adds version 2 without losing version 1.
            r2 = inbox.ingest("src_a", "msg_101", {"pair": "ETHUSDT", "entry": 1677, "targets": [1748, 1813]})
            self.assertEqual(r2.status, "updated")
            self.assertEqual(r2.record.version, 2)
            self.assertNotEqual(r2.record.content_hash, r1.record.content_hash)

            hist = inbox.history("src_a", "msg_101")
            self.assertEqual(len(hist), 2)
            self.assertEqual(hist[0].payload["targets"], [1748])
            self.assertEqual(hist[1].payload["targets"], [1748, 1813])

    def test_cursor_upsert(self) -> None:
        with EventInbox(":memory:") as inbox:
            self.assertIsNone(inbox.get_cursor("src_a"))
            inbox.set_cursor("src_a", "1001")
            self.assertEqual(inbox.get_cursor("src_a"), "1001")
            inbox.set_cursor("src_a", "1050")
            self.assertEqual(inbox.get_cursor("src_a"), "1050")

    def test_empty_identifiers_rejected(self) -> None:
        with EventInbox(":memory:") as inbox:
            with self.assertRaises(ValueError):
                inbox.ingest("", "msg_1", {"a": 1})
            with self.assertRaises(ValueError):
                inbox.ingest("src_a", "   ", {"a": 1})
            with self.assertRaises(ValueError):
                inbox.ingest("src_a", "msg_1", {"a": 1}, idempotency_key="   ")


class TestFaultDrills(unittest.TestCase):
    """Fault-injection and idempotency verification drills on file-backed SQLite."""

    def test_idempotency_key_duplicate_and_payload_conflict(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "ledger.sqlite3"
            with EventInbox(db_path) as inbox:
                first = inbox.ingest(
                    "src_a",
                    "msg_200",
                    {"pair": "BTCUSDT", "entry": 64000, "stop": 62500},
                    idempotency_key="dlv-9001",
                )
                self.assertEqual(first.status, "created")

                # Exact retry with the same idempotency_key is a clean duplicate.
                retry = inbox.ingest(
                    "src_a",
                    "msg_200",
                    {"stop": 62500, "entry": 64000, "pair": "BTCUSDT"},
                    idempotency_key="dlv-9001",
                )
                self.assertEqual(retry.status, "duplicate")
                self.assertEqual(retry.record.version, 1)

                # Same idempotency_key with mutated payload fails closed as conflict,
                # preserving the original committed row untouched.
                conflict = inbox.ingest(
                    "src_a",
                    "msg_200",
                    {"pair": "BTCUSDT", "entry": 64000, "stop": 61000},
                    idempotency_key="dlv-9001",
                )
                self.assertEqual(conflict.status, "conflict")
                self.assertEqual(conflict.record.version, 1)
                self.assertEqual(conflict.record.payload["stop"], 62500)
                self.assertIsNotNone(conflict.conflicting_hash)
                self.assertNotEqual(conflict.conflicting_hash, conflict.record.content_hash)

                # History still contains only the original immutable version.
                hist = inbox.history("src_a", "msg_200")
                self.assertEqual(len(hist), 1)
                self.assertEqual(hist[0].payload["stop"], 62500)

                # Legitimate new delivery with a new idempotency_key appends v2.
                v2 = inbox.ingest(
                    "src_a",
                    "msg_200",
                    {"pair": "BTCUSDT", "entry": 64000, "stop": 61000},
                    idempotency_key="dlv-9002",
                )
                self.assertEqual(v2.status, "updated")
                self.assertEqual(v2.record.version, 2)
                self.assertEqual(len(inbox.history("src_a", "msg_200")), 2)

    def test_crash_before_ack_replay_on_file_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "crash_drill.sqlite3"
            payload = {"pair": "ETHUSDT", "entry": 1677, "stop": 1631}

            def _simulate_crash(_: object) -> None:
                raise RuntimeError("simulated worker crash after commit, before ack")

            # Process 1 commits both the event and cursor, then crashes before acking upstream.
            inbox1 = EventInbox(db_path)
            try:
                with self.assertRaises(RuntimeError):
                    inbox1.ingest_with_cursor(
                        "src_a",
                        "msg_301",
                        payload,
                        cursor_value="offset-301",
                        idempotency_key="dlv-301",
                        after_commit_hook=_simulate_crash,
                    )
            finally:
                inbox1.close()

            # Process 2 restarts from a fresh connection and replays the unacknowledged delivery.
            with EventInbox(db_path) as inbox2:
                replay = inbox2.ingest_with_cursor(
                    "src_a",
                    "msg_301",
                    payload,
                    cursor_value="offset-301",
                    idempotency_key="dlv-301",
                )
                self.assertEqual(replay.status, "duplicate")
                self.assertEqual(replay.record.version, 1)
                self.assertEqual(inbox2.get_cursor("src_a"), "offset-301")
                self.assertEqual(len(inbox2.history("src_a", "msg_301")), 1)

    def test_sqlite_busy_retry_recovers_after_contending_writer_releases(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "busy_drill.sqlite3"
            # Initialize schema and WAL mode first.
            with EventInbox(db_path):
                pass

            lock_acquired = threading.Event()
            release_lock = threading.Event()

            def _hold_write_lock() -> None:
                conn = sqlite3.connect(str(db_path), isolation_level=None)
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    lock_acquired.set()
                    release_lock.wait(timeout=2.0)
                    conn.execute("ROLLBACK")
                finally:
                    conn.close()

            holder = threading.Thread(target=_hold_write_lock, daemon=True)
            holder.start()
            self.assertTrue(lock_acquired.wait(timeout=2.0))

            def _release_soon() -> None:
                time.sleep(0.06)
                release_lock.set()

            releaser = threading.Thread(target=_release_soon, daemon=True)
            releaser.start()

            try:
                with EventInbox(db_path, busy_timeout_ms=25, max_busy_retries=8, retry_backoff_s=0.02) as inbox:
                    res = inbox.ingest("src_a", "msg_busy", {"pair": "SOLUSDT", "entry": 140})
                    self.assertEqual(res.status, "created")
                    self.assertEqual(res.record.version, 1)
            finally:
                release_lock.set()
                holder.join(timeout=2.0)
                releaser.join(timeout=2.0)

    def test_sqlite_busy_exhausted_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "busy_fail.sqlite3"
            with EventInbox(db_path):
                pass

            blocker = sqlite3.connect(str(db_path), isolation_level=None)
            try:
                with EventInbox(db_path, busy_timeout_ms=10, max_busy_retries=1, retry_backoff_s=0.005) as inbox:
                    blocker.execute("BEGIN IMMEDIATE")
                    with self.assertRaises(sqlite3.OperationalError):
                        inbox.ingest("src_a", "msg_blocked", {"pair": "SOLUSDT", "entry": 140})
            finally:
                if blocker.in_transaction:
                    blocker.execute("ROLLBACK")
                blocker.close()

            # Confirm zero partial rows were committed during the failed write.
            with EventInbox(db_path) as check:
                self.assertEqual(check.history("src_a", "msg_blocked"), [])


class TestSizing(unittest.TestCase):
    def test_long_sizing_matches_portfolio_example(self) -> None:
        order = size_position(risk_budget=100, entry=1677, stop=1631, side="long", qty_step="0.01")
        self.assertEqual(order.stop_distance, Decimal("46"))
        self.assertEqual(order.units, Decimal("2.17"))
        self.assertEqual(order.notional_value, Decimal("3639.09"))
        self.assertEqual(order.max_loss_at_stop, Decimal("99.82"))
        self.assertLessEqual(order.max_loss_at_stop, Decimal("100.00"))

    def test_short_sizing_and_fees(self) -> None:
        order = size_position(
            risk_budget=100,
            entry=200,
            stop=210,
            side="short",
            qty_step="0.1",
            fee_bps_roundtrip=10,
        )
        # loss per unit = 10 + 200 * 0.001 = 10.20 -> floor(100 / 10.20 to 0.1) = 9.8
        self.assertEqual(order.units, Decimal("9.8"))
        self.assertLessEqual(order.max_loss_at_stop, Decimal("100.00"))

    def test_invalid_stops_rejected(self) -> None:
        with self.assertRaises(ValueError):
            size_position(risk_budget=100, entry=1677, stop=1700, side="long")
        with self.assertRaises(ValueError):
            size_position(risk_budget=100, entry=1677, stop=1600, side="short")
        with self.assertRaises(ValueError):
            size_position(risk_budget=0, entry=1677, stop=1631, side="long")

    def test_budget_below_single_step_floors_to_zero_units(self) -> None:
        order = size_position(risk_budget="5", entry="1000", stop="900", side="long", qty_step="0.1")
        self.assertEqual(order.units, Decimal("0.0"))
        self.assertEqual(order.max_loss_at_stop, Decimal("0.00"))

    def test_deterministic_decimal_invariants_across_edge_grid(self) -> None:
        budgets = [Decimal("1"), Decimal("25.50"), Decimal("100"), Decimal("10000")]
        entries = [Decimal("0.0045"), Decimal("19.99"), Decimal("1677.125"), Decimal("64250")]
        steps = [Decimal("0.0001"), Decimal("0.01"), Decimal("0.1"), Decimal("1")]
        fees = [Decimal("0"), Decimal("8"), Decimal("35")]
        for budget in budgets:
            for entry in entries:
                for step in steps:
                    for fee in fees:
                        for side, stop in (("long", entry * Decimal("0.97")), ("short", entry * Decimal("1.03"))):
                            order = size_position(
                                risk_budget=budget,
                                entry=entry,
                                stop=stop,
                                side=side,
                                qty_step=step,
                                fee_bps_roundtrip=fee,
                            )
                            self.assertGreaterEqual(order.units, Decimal("0"))
                            self.assertEqual(order.units % step, Decimal("0"))
                            self.assertGreaterEqual(order.max_loss_at_stop, Decimal("0"))
                            self.assertLessEqual(order.max_loss_at_stop, budget)


class TestReleaseGate(unittest.TestCase):
    def test_seal_pass_tamper_and_missing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "rules.py").write_text("RISK = 0.01\n", encoding="utf-8")
            (root / "config.json").write_text('{"step": "0.01"}\n', encoding="utf-8")

            manifest = seal_manifest(root, ["rules.py", "config.json"])
            ok = verify_manifest(root, manifest)
            self.assertTrue(ok.passed)
            self.assertEqual(ok.checked, 2)
            self.assertEqual(ok.mismatches, ())
            self.assertEqual(ok.missing, ())

            # Changing a single byte fails the gate.
            (root / "rules.py").write_text("RISK = 0.02\n", encoding="utf-8")
            tampered = verify_manifest(root, manifest)
            self.assertFalse(tampered.passed)
            self.assertEqual(tampered.mismatches, ("rules.py",))

            # Removing a file fails with missing.
            (root / "config.json").unlink()
            missing = verify_manifest(root, manifest)
            self.assertFalse(missing.passed)
            self.assertEqual(missing.missing, ("config.json",))

    def test_seal_missing_file_raises(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(FileNotFoundError):
                seal_manifest(Path(tmp), ["does_not_exist.py"])


if __name__ == "__main__":
    unittest.main()
