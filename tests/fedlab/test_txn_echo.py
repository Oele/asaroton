"""Exercise transaction echoes with queued sync responses and no server."""
import itertools
import sys
import unittest
from pathlib import Path
from queue import Queue
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import txnechotest as lab


ROUNDS = 6  # One more than the second device's timeline limit.
REDACTION = 2 * ROUNDS + 2  # After the target message.


class TransactionEcho(unittest.TestCase):
    def outcomes(self, *, copies=None, reuse=None, early=(), other=None, error_at=None, wrong_txn=None, delayed=None):
        pending = Queue()
        sent = []
        delays = itertools.count()

        def request(method, path, body=None, token=None):
            if path.endswith("/login"):
                return 200, {"user_id": "@ada:test", "access_token": "second"}
            if path.endswith("/createRoom"):
                return 200, {"room_id": "!room:test"}
            if "msc4140.delay=" in path:
                delay_id = f"delay-{next(delays)}"
                unsigned = (delayed or (lambda known: known))({"delay_id": delay_id})
                pending.put([{"event_id": f"${delay_id}", "content": body, "unsigned": unsigned}])
                return 200, {"delay_id": delay_id}
            if method == "PUT":
                n = len(sent) + 1
                txn = path.rsplit("/", 1)[1]
                if n == wrong_txn:
                    txn = "unrelated"
                event = {
                    "event_id": f"${n - 1 if n == reuse else n}",
                    "type": "m.room.redaction" if "/redact/" in path else "m.room.message",
                    "sender": "@ada:test", "unsigned": {"transaction_id": txn},
                }
                sent.append(event)
                count = (copies or {}).get(n, 1)
                if n in early or not count:
                    pending.put([])  # The first poll wakes before the echo.
                pending.put([event] * count)
                return 200, {"event_id": event["event_id"]}

            self.assertIn("/sync?", path)
            events = []
            if token == "second":
                events = [dict(e, unsigned={}) for e in sent[-5:]]
                if other:
                    events = other(events)
            elif "since=" in path or "pos=" in path:
                events = pending.get(timeout=3)
                if len(sent) == error_at:
                    raise ConnectionResetError("sync interrupted")
            if method == "GET":
                rooms = {"join": {"!room:test": {"timeline": {"events": events}}}}
                return 200, {"next_batch": "b", "rooms": rooms}
            return 200, {"pos": "p", "rooms": {"!room:test": {"timeline": events}}}

        hs = Mock()
        hs.register.return_value = "@ada:test", "first"
        hs.req.side_effect = request
        with patch.object(lab, "ROUNDS", ROUNDS), patch.object(lab, "check") as check:
            lab.run(hs, {})
        self.assertEqual(len(sent), REDACTION)
        self.assertTrue(pending.empty())
        self.assertEqual(check.call_count, 6)
        return [bool(call.args[0]) for call in check.call_args_list]

    def test_early_wake_allows_one_catch_up(self):
        self.assertEqual(self.outcomes(early=(1, ROUNDS + 1, REDACTION)), [True] * 6)

    def test_duplicate_cannot_hide_missing_echo(self):
        for i, first in enumerate((1, ROUNDS + 1)):
            with self.subTest(first=first):
                self.assertFalse(self.outcomes(copies={first: 2, first + 1: 0})[i])

    def test_distinct_sends_require_distinct_event_ids(self):
        for i, second in enumerate((2, ROUNDS + 2)):
            with self.subTest(second=second):
                self.assertFalse(self.outcomes(reuse=second)[i])

    def test_wrong_transaction_id(self):
        for i, n in ((0, 1), (1, ROUNDS + 1), (3, REDACTION)):
            with self.subTest(n=n):
                self.assertFalse(self.outcomes(wrong_txn=n)[i])

    def test_other_device_receives_exact_window_without_transaction_ids(self):
        changes = {
            "missing": lambda events: events[:-1],
            "stale": lambda events: [dict(events[0], event_id="$old"), *events[1:]],
            "reordered": lambda events: list(reversed(events)),
            "duplicate": lambda events: [*events[:-1], events[0]],
            "leak": lambda events: [dict(events[0], unsigned={"transaction_id": "leak"}), *events[1:]],
        }
        for name, change in changes.items():
            with self.subTest(change=name):
                self.assertFalse(self.outcomes(other=change)[2])

    def test_duplicate_redaction(self):
        self.assertFalse(self.outcomes(copies={REDACTION: 2})[3])

    def test_delayed_event_needs_its_delay_id_and_no_transaction_id(self):
        changes = {
            "no delay ID": lambda known: {},
            "another one's": lambda known: {"delay_id": "delay-x"},
            "transaction ID": lambda known: {**known, "transaction_id": "invented"},
        }
        for name, change in changes.items():
            with self.subTest(change=name):
                self.assertEqual(self.outcomes(delayed=change), [True] * 4 + [False] * 2)

    def test_poll_failure_reaches_caller(self):
        for n in (1, ROUNDS + 1, REDACTION):
            with self.subTest(n=n), self.assertRaisesRegex(ConnectionResetError, "sync interrupted"):
                self.outcomes(error_at=n)


if __name__ == "__main__":
    unittest.main()
