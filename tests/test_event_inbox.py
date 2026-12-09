import tempfile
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
        self.assertEqual(order.units, Decimal("9.8"))
        self.assertLessEqual(order.max_loss_at_stop, Decimal("100.00"))

    def test_invalid_stops_rejected(self) -> None:
        with self.assertRaises(ValueError):
            size_position(risk_budget=100, entry=1677, stop=1700, side="long")
        with self.assertRaises(ValueError):
            size_position(risk_budget=100, entry=1677, stop=1600, side="short")
        with self.assertRaises(ValueError):
            size_position(risk_budget=0, entry=1677, stop=1631, side="long")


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

            (root / "rules.py").write_text("RISK = 0.02\n", encoding="utf-8")
            tampered = verify_manifest(root, manifest)
            self.assertFalse(tampered.passed)
            self.assertEqual(tampered.mismatches, ("rules.py",))

            (root / "config.json").unlink()
            missing = verify_manifest(root, manifest)
            self.assertFalse(missing.passed)
            self.assertEqual(missing.missing, ("config.json",))


if __name__ == "__main__":
    unittest.main()
