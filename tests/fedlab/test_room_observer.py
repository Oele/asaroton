"""First observations of encrypted rooms, with a second sync to catch late changes."""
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


class RoomObserver(unittest.TestCase):
    def setUp(self):
        self.duplicate = self.partial = self.missing_fresh = self.interrupt = False
        self.observed, self.fresh = [], []
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.object(fedlab, "failures", []))
        clock = Mock()
        clock.monotonic.return_value = 0
        threads = Mock(wraps=threading)
        threads.Event.side_effect = lambda: self.stop
        self.enterContext(patch.multiple(lab, ROOMS=4, time=clock, threading=threads,
                                         wait_for=self.wait_for))

    def register(self, name):
        self.stop, self.created, self.observing = (threading.Event() for _ in range(3))
        self.batch = threading.Barrier(4, timeout=2) if name in ("creator2", "creator3") else None
        self.rooms = []
        self.polls = 0
        return name, name

    def wait_for(self, condition, *args):
        # Both the first snapshot and its later update have been consumed.
        self.assertTrue(self.observing.wait(2))
        return condition()

    def req(self, method, path, body, token=None):
        if path.endswith("/login"):
            return 200, {"access_token": body["identifier"]["user"]}
        if path.endswith("/createRoom"):
            if self.batch:
                self.batch.wait()
            room = "!same" if self.duplicate else "!" + body["name"].replace(" ", "")
            self.rooms.append(room)
            if len(self.rooms) == lab.ROOMS:
                self.created.set()
            return 200, {"room_id": room}
        self.assertTrue(self.created.wait(2))
        if path.endswith("/sync?timeout=0"):
            self.fresh.append(token)
            return 200, {"rooms": {"join": {} if self.missing_fresh else dict.fromkeys(self.rooms)}}
        self.polls += 1
        if self.polls == 1:
            self.observed.append((token, method))
        if self.polls == 3:
            self.observing.set()
            self.assertTrue(self.stop.wait(2))
            if self.interrupt:
                raise OSError("watcher disconnected")
        types = lab.WHOLE - {"m.room.encryption"} if self.partial and self.polls == 1 else lab.WHOLE
        state = [{"type": t} for t in types]
        if path.startswith(lab.SLIDING):
            return 200, {"pos": str(self.polls), "rooms": {r: {"required_state": state} for r in self.rooms}}
        return 200, {"next_batch": str(self.polls), "rooms": {"join": {
            r: {"state": {"events": state}} for r in self.rooms}}}

    def test_complete_rooms_in_both_modes_and_batch_sizes(self):
        lab.first_sync(self)
        self.assertEqual(self.observed, [("creator0", "POST"), ("creator1", "GET"),
                                         ("creator2", "POST"), ("creator3", "GET")])
        self.assertEqual(self.fresh, ["creator1", "creator3"])
        self.assertEqual(fedlab.failures, [])

    def test_same_room_id_does_not_count_as_four_rooms(self):
        self.duplicate = True
        lab.first_sync(self)
        self.assertEqual(len(fedlab.failures), 4)

    def test_later_state_cannot_repair_the_first_answer(self):
        self.partial = True
        lab.first_sync(self)
        self.assertEqual(len(fedlab.failures), 4)

    def test_fresh_classic_sync_still_needs_all_rooms(self):
        self.missing_fresh = True
        lab.first_sync(self)
        self.assertEqual(len(fedlab.failures), 2)

    def test_outstanding_poll_fails_after_all_rooms_arrive(self):
        self.interrupt = True
        with self.assertRaisesRegex(OSError, "watcher disconnected"):
            lab.first_sync(self)

    def test_creation_error_stops_the_pending_poll(self):
        started = threading.Event()
        finished = threading.Event()
        request = self.req

        def fail_creation(method, path, body, token=None):
            if path.startswith(lab.SLIDING):
                started.set()
                self.assertTrue(self.stop.wait(2))
                finished.set()
                return 200, {"pos": "1"}
            if path.endswith("/createRoom"):
                self.assertTrue(started.wait(2))
                return 500, {"error": "creation failed"}
            return request(method, path, body, token)

        with patch.object(self, "req", fail_creation), self.assertRaisesRegex(AssertionError, "creation failed"):
            lab.first_sync(self)
        self.assertTrue(finished.is_set())


if __name__ == "__main__":
    unittest.main()
