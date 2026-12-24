"""Exercise a shutdown with two syncs and two pending writes, without sockets."""
import io
import sys
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import stoptest as lab
    import fedlab


class StopWorkers(unittest.TestCase):
    def setUp(self):
        self.pending = threading.Barrier(5, timeout=3)
        self.stopped = threading.Event()
        self.stored = {}
        self.retries = []
        self.pending_at = "-7"
        self.error = None
        self.hs = Mock()
        self.hs.register.side_effect = lambda name: (name, name)
        self.hs.req.side_effect = self.request
        self.hs.proc.wait.return_value = 0
        self.hs.proc.send_signal.side_effect = lambda sig: self.stopped.set()
        self.hs.log_lines.return_value = ["stopped"]
        clock, rng = Mock(), Mock()
        clock.monotonic.return_value = 1
        clock.sleep.side_effect = self.before_stop
        rng.Random.return_value.random.return_value = 1  # always wait for a reply
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.object(fedlab, "failures", []))
        self.enterContext(patch.multiple(lab, ROUNDS=1, KILLS=0, WRITERS=2, time=clock, random=rng, query=self.query, wait_for=Mock()))

    def before_stop(self, seconds):
        self.pending.wait()
        lab.time.monotonic.return_value = 2

    def await_stop(self):
        self.pending.wait()
        self.assertTrue(self.stopped.wait(3))

    def request(self, method, path, body, token):
        if "timeout=25000" in path:
            self.await_stop()
        if method != "PUT":
            return 200, {"room_id": "!room", "next_batch": "b", "pos": "p"}
        txn = body["body"]
        if self.hs.start.called:
            self.retries.append((txn, token))
        elif txn.endswith(self.pending_at):
            self.await_stop()
            if token == "bob" and self.error:
                if isinstance(self.error, Exception):
                    raise self.error
                return 500, {"error": self.error}
            raise ConnectionResetError("lost reply")
        self.stored[txn] = "$" + txn
        return 200, {"event_id": self.stored[txn]}

    def query(self, sql):
        if "NOT EXISTS" in sql:
            return []
        if "count(*)" in sql:
            return [(0,)]
        return list(self.stored.items())

    def test_error_reply_fails_the_round(self):
        # Twelve earlier replies already satisfy the lab's aggregate count.
        self.error = "write failed"
        with self.assertRaisesRegex(AssertionError, "write failed"):
            lab.run(self.hs, {})
        self.hs.start.assert_not_called()

    def test_round_without_acknowledgements(self):
        self.pending_at = "-1"
        with self.assertRaisesRegex(AssertionError, "no acknowledged writes"):
            lab.run(self.hs, {})
        self.hs.start.assert_not_called()

    def test_unexpected_error_is_not_a_lost_reply(self):
        self.error = ValueError("invalid JSON")
        with self.assertRaisesRegex(ValueError, "invalid JSON"):
            lab.run(self.hs, {})
        self.hs.start.assert_not_called()

    def test_disconnect_before_shutdown_is_an_error(self):
        def disconnected(method, path, body, token):
            if method == "PUT":
                raise ConnectionResetError("early disconnect")
            return 200, {"room_id": "!room", "next_batch": "b", "pos": "p"}

        self.hs.req.side_effect = disconnected
        # Ensure the writers handle the disconnect before the signal is sent.
        with lab.ThreadPoolExecutor(4) as pool, patch.object(lab, "ThreadPoolExecutor", return_value=pool):
            lab.time.sleep.side_effect = lambda seconds: pool.shutdown()
            with self.assertRaisesRegex(ConnectionResetError, "early disconnect"):
                lab.run(self.hs, {})
        self.hs.start.assert_not_called()

    def test_lost_replies_are_retried_after_restart(self):
        lab.run(self.hs, {})
        self.assertCountEqual(self.retries, [("stop-0-0-7", "alice"), ("stop-0-1-7", "bob")])
        self.assertEqual(fedlab.failures, [])


if __name__ == "__main__":
    unittest.main()
