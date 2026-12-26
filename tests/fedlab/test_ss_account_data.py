"""Exercise the sliding sync follower and room writer without a server."""
import sys
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import ssaccountdatatest as lab


class AccountDataWorkers(unittest.TestCase):
    def setUp(self):
        self.started = threading.Event()
        self.written = threading.Event()
        self.stop = threading.Event()
        self.hs = Mock()
        self.hs.register.side_effect = lambda name: (name, name)
        self.hs.req.side_effect = self.request
        self.send = Mock(return_value=(200, {"event_id": "$event"}))
        self.write = Mock(return_value=(200, {}))
        self.sync = Mock(side_effect=self.follow)
        self.check = self.enterContext(patch.object(lab, "check"))
        threads = Mock(wraps=threading)
        threads.Event.return_value = self.stop
        clock = Mock(wraps=time)
        clock.sleep.side_effect = lambda _: time.sleep(0)
        random = Mock()
        random.Random.return_value.uniform.return_value = 0.15  # Send immediately.
        self.enterContext(patch.multiple(lab, ROUNDS=1, nothing_set=Mock(), threading=threads, time=clock, random=random))
        self.addCleanup(self.stop.set)

    def request(self, method, path, body, token):
        if path.startswith(lab.SLIDING):
            self.started.set()
            return self.sync()
        if "/send/" in path:
            return self.send()
        if "/account_data/" in path:
            self.assertTrue(self.started.wait(2))
            self.content = body
            self.written.set()
            return self.write()
        return 200, {"room_id": "!room:test"}

    def follow(self):
        if self.sync.call_count == 1:
            self.assertTrue(self.written.wait(2))
            change = {"type": "m.ignored_user_list", "content": self.content}
            return 200, {"pos": "1", "extensions": {"account_data": {"global": [change]}}}
        self.assertTrue(self.stop.wait(2))
        return 200, {"pos": "2"}

    def test_receives_ignore_list(self):
        lab.run(self.hs, {})
        self.send.assert_called_once()
        self.assertTrue(self.check.called)
        self.assertTrue(all(call.args[0] for call in self.check.call_args_list))
        self.assertTrue(self.stop.is_set())

    def test_rejected_message(self):
        self.send.return_value = 500, {"error": "send failed"}
        with self.assertRaises(AssertionError):
            lab.run(self.hs, {})

    def test_missing_event_id(self):
        self.send.return_value = 200, {}
        with self.assertRaises(AssertionError):
            lab.run(self.hs, {})

    def test_send_exception(self):
        self.send.side_effect = OSError("send interrupted")
        with self.assertRaisesRegex(OSError, "send interrupted"):
            lab.run(self.hs, {})

    def test_sync_exception_ends_wait(self):
        def interrupted():
            self.assertTrue(self.written.wait(2))
            raise OSError("sync interrupted")

        self.sync.side_effect = interrupted
        # Count requested delays instead of relying on wall-clock timing.
        def elapsed():
            return sum(call.args[0] for call in lab.time.sleep.call_args_list)

        lab.time.time.side_effect = lab.time.monotonic.side_effect = elapsed
        with self.assertRaisesRegex(OSError, "sync interrupted"):
            lab.run(self.hs, {})
        self.assertLess(elapsed(), lab.WITHIN)

    def test_failed_write_stops_follower(self):
        self.write.return_value = 500, {"error": "write failed"}
        with self.assertRaises(AssertionError):
            lab.run(self.hs, {})
        self.assertTrue(self.stop.is_set())


if __name__ == "__main__":
    unittest.main()
