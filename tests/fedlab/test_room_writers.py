"""Exercise room creation, invitations and messages while classic sync runs."""
import io
import sys
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import createroomtest as lab
    import fedlab


class BusySync(unittest.TestCase):
    def setUp(self):
        self.fail_at = self.duplicate = None
        self.stop = threading.Event()
        self.pending = {user: threading.Event() for user in ("busy", "host", "messages")}
        self.counts = dict.fromkeys(self.pending, 0)
        self.delivered = False
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.object(fedlab, "failures", []))
        threads = Mock(wraps=threading)
        threads.Event.return_value = self.stop
        clock = Mock()
        clock.monotonic.side_effect = [0, 1, 6]
        self.enterContext(patch.multiple(lab, time=clock, threading=threads))

    def register(self, name):
        return name, name

    def write(self, user):
        self.counts[user] += 1
        n = self.counts[user]
        # Six writes already suffice for the lab. Hold the seventh response
        # until the reader stops, so it must still check every last request.
        if n == 7:
            self.pending[user].set()
            self.assertTrue(self.stop.wait(2))
            if self.fail_at == user:
                return 500, {"error": user + " failed"}
        if self.duplicate == user and n == 2:
            n = 1
        return 200, {"room_id": f"!{user}{n}"}

    def message(self, token, room, body):
        st, _ = self.write("messages")
        if st != 200:
            raise OSError("message failed")

    def req(self, method, path, body, token=None):
        if path.endswith("/login"):
            return 200, {"access_token": "reader"}
        if path.endswith("/createRoom"):
            if body.get("name") == "Old room":
                return 200, {"room_id": "!old"}
            return self.write(token)
        if path.endswith("/sync?timeout=0") or self.delivered:
            return 200, {"next_batch": "token"}
        for pending in self.pending.values():
            self.assertTrue(pending.wait(2))
        if self.fail_at == "reader":
            raise OSError("sync failed")
        self.delivered = True
        invites = {f"!host{i}": {} for i in range(1, 8) if self.duplicate != "host" or i != 2}
        events = [{"type": "m.room.message", "content": {"body": f"message {i}"}} for i in range(7)]
        return 200, {"next_batch": "next", "rooms": {
            "invite": invites, "join": {"!old": {"timeline": {"events": events}}}}}

    def test_all_writes_arrive(self):
        lab.busy_sync(self)
        self.assertEqual(self.counts, dict.fromkeys(self.pending, 7))
        self.assertEqual(fedlab.failures, [])

    def test_late_room_failure(self):
        self.fail_at = "busy"
        with self.assertRaisesRegex(AssertionError, "busy failed"):
            lab.busy_sync(self)

    def test_late_invitation_failure(self):
        self.fail_at = "host"
        with self.assertRaisesRegex(AssertionError, "host failed"):
            lab.busy_sync(self)

    def test_late_message_failure(self):
        self.fail_at = "messages"
        with self.assertRaisesRegex(OSError, "message failed"):
            lab.busy_sync(self)

    def test_failed_sync_stops_workers(self):
        self.fail_at = "reader"
        with self.assertRaisesRegex(OSError, "sync failed"):
            lab.busy_sync(self)
        self.assertTrue(self.stop.is_set())

    def test_repeated_created_room(self):
        self.duplicate = "busy"
        lab.busy_sync(self)
        self.assertEqual(len(fedlab.failures), 1)

    def test_repeated_invited_room(self):
        self.duplicate = "host"
        lab.busy_sync(self)
        self.assertEqual(len(fedlab.failures), 1)


if __name__ == "__main__":
    unittest.main()
