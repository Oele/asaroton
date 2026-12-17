"""Check both federation retry deadlines and receipts without running a server."""
import json
import sqlite3
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedsendertest as lab


class SenderRestart(unittest.TestCase):
    def setUp(self):
        messages = {"@bob:remote": {"*": {"marker": "restart-1"}}}
        self.edu = {"edu_type": "m.direct_to_device", "content": {"message_id": "original", "messages": messages}}
        self.first = ("7", self.edu, 105.5)
        self.rows = [("7", self.edu, 116.0)]
        self.interval = 10
        # A response takes half a second. Waiting 5 or 10 s from the request
        # alone would still allow the next attempt before the saved deadline.
        self.attempts = [self.request(100, 100000), self.request(105.5, 105500), self.request(116, 105500)]
        self.peer = Mock(label="restart")
        self.peer.count.return_value = 2
        self.peer.requests.side_effect = lambda: self.attempts[:self.peer.count()]
        self.enterContext(patch.object(lab, "check", self.assertTrue))
        self.enterContext(patch.object(lab, "wait_for", lambda cond, *args, **kwargs: cond()))
        self.enterContext(patch.object(lab, "pending_rows", self.pending))
        self.delivery = self.enterContext(patch.object(lab, "wait_for_delivery", side_effect=self.deliver))

    def request(self, arrival, origin):
        body = {"origin_server_ts": origin, "edus": [self.edu]}
        return {"t": arrival, "txn": "txn-1", "body": body, "raw": json.dumps(body).encode()}

    def pending(self, peer, seconds=5):
        if seconds == self.interval and self.rows:
            return self.rows
        # The final request arrives without observing the expected row.
        peer.count.return_value = 3
        return []

    def deliver(self, peer, attempts):
        peer.count.return_value = 3
        return self.attempts

    def test_delivery_on_both_deadlines(self):
        lab.check_restart_retries(self.peer, self.first)
        self.delivery.assert_called_once_with(self.peer, 3)

    def test_failure_in_same_millisecond_as_retry(self):
        self.attempts[1]["t"] = 106.0008
        lab.check_restart_retries(self.peer, self.first)

    def test_early_first_retry(self):
        self.attempts[1]["t"] = 105.4
        with self.assertRaises(AssertionError):
            lab.check_restart_retries(self.peer, self.first)

    def test_early_final_retry(self):
        self.attempts[2]["t"] = 115.9
        with self.assertRaises(AssertionError):
            lab.check_restart_retries(self.peer, self.first)

    def test_repeated_five_second_interval(self):
        self.interval = 5
        self.rows = [("7", self.edu, 111.0)]
        self.attempts[2]["t"] = 111.0
        with self.assertRaises(AssertionError):
            lab.check_restart_retries(self.peer, self.first)

    def test_missing_pending_row(self):
        self.rows = []
        with self.assertRaises(AssertionError):
            lab.check_restart_retries(self.peer, self.first)

    def test_replaced_row_or_edu(self):
        changed = {**self.edu, "content": {**self.edu["content"], "message_id": "replacement"}}
        for row in [("8", self.edu, 116.0), ("7", changed, 116.0)]:
            with self.subTest(row=row), self.assertRaises(AssertionError):
                self.rows = [row]
                lab.check_restart_retries(self.peer, self.first)

    def test_stale_deadline(self):
        # A stale failure timestamp at 105 predates the second request at 105.5.
        self.rows = [("7", self.edu, 115.0)]
        with self.assertRaises(AssertionError):
            lab.check_restart_retries(self.peer, self.first)


class DeliveryReceipt(unittest.TestCase):
    def setUp(self):
        # Exercise the lab's actual receipt query against a minimal in-memory fixture.
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE federation_destinations (destination, last_successful_ts,
                failure_ts, retry_last_ts, retry_interval_ms, last_failure);
            CREATE TABLE federation_outbox (destination);
            INSERT INTO federation_destinations VALUES ('peer.test', 15000, NULL, NULL, 0, NULL);
            INSERT INTO federation_outbox VALUES ('other.test');
        """)
        self.peer = Mock(label="peer")
        self.peer.name = "peer.test"
        self.peer.count.return_value = 2
        self.peer.requests.return_value = [{"t": 10}, {"t": 15.0008}]
        self.enterContext(patch.object(lab, "check", self.assertTrue))
        self.enterContext(patch.object(lab, "wait_for", lambda cond, *args: cond()))
        self.enterContext(patch.object(lab, "query", lambda sql: self.db.execute(sql).fetchall()))

    def test_receipt_in_same_millisecond_and_other_queue(self):
        self.assertEqual(lab.wait_for_delivery(self.peer, 2), self.peer.requests.return_value)

    def test_previous_receipt_is_not_enough(self):
        self.db.execute("UPDATE federation_destinations SET last_successful_ts = 14999")
        with self.assertRaises(AssertionError):
            lab.wait_for_delivery(self.peer, 2)

    def test_pending_message_or_failure_record(self):
        for field in ("failure_ts", "retry_last_ts", "retry_interval_ms", "last_failure"):
            with self.subTest(field=field):
                self.db.execute(f"UPDATE federation_destinations SET {field} = 1")
                with self.assertRaises(AssertionError):
                    lab.wait_for_delivery(self.peer, 2)
                self.db.rollback()
        self.db.execute("INSERT INTO federation_outbox VALUES ('peer.test')")
        with self.assertRaises(AssertionError):
            lab.wait_for_delivery(self.peer, 2)


if __name__ == "__main__":
    unittest.main()
