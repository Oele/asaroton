"""Exercise both interrupted request batches without sockets or PostgreSQL."""
import io
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import droppedrequesttest as lab
    import fedlab


class RetryReadback(Exception):
    """Stop when the lab starts checking the rows written by retries."""


class InterruptedRequests(unittest.TestCase):
    def setUp(self):
        self.hs = Mock(client_port=1234)
        self.hs.register.side_effect = lambda name: (name, name)
        self.hs.req.return_value = (200, {"room_id": "!r:test", "next_batch": "b",
                                          "pos": "p", "event_id": "$test"})
        self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(patch.multiple(lab, THREADS=2, ROUNDS=1, AGAIN=2))
        self.enterContext(patch.object(lab.time, "sleep"))
        self.enterContext(patch.object(lab, "cut_off_while_waiting"))
        self.enterContext(patch.object(fedlab, "failures", []))
        self.enterContext(patch.object(lab, "query", side_effect=self.query))
        self.settle = self.enterContext(patch.object(lab, "settle", return_value=True))

    def query(self, sql):
        if self.settle.call_count == 2:
            raise RetryReadback
        return [] if "pg_stat_activity" in sql else [["0"]]

    def check_worker_error(self, completed_batches):
        error = ConnectionResetError("send failed")
        # One worker succeeds and the other fails in the selected batch.
        responses = [None] * (2 * completed_batches + 1) + [error]
        self.settle.side_effect = [True] * completed_batches + [AssertionError("settled a failed batch")]
        with patch.object(lab, "cut_off", side_effect=responses), self.assertRaises(OSError) as raised:
            lab.run(self.hs, {})
        self.assertIs(raised.exception, error)
        self.assertEqual(self.settle.call_count, completed_batches)

    def test_storm_worker_error(self):
        self.check_worker_error(0)

    def test_retry_worker_error(self):
        self.check_worker_error(1)

    def check_retries(self, settled):
        self.settle.side_effect = [True, settled]
        with patch.object(lab, "cut_off"), self.assertRaises(RetryReadback):
            lab.run(self.hs, {})
        self.assertEqual(len(fedlab.failures), 0 if settled else 1)

    def test_unsettled_retries_fail_the_lab(self):
        self.check_retries(False)

    def test_settled_retries_pass(self):
        self.check_retries(True)

    def test_uneven_batches_send_every_retry(self):
        with patch.object(lab, "AGAIN", 3):
            self.check_retries(True)
        retries = [call for call in self.hs.req.call_args_list if "/again-" in call.args[1]]
        self.assertEqual(len(retries), 3)

    def test_socket_has_a_timeout(self):
        with patch.object(lab.socket, "create_connection") as connect:
            lab.cut_off(1234, b"request", 0)
        self.assertGreater(connect.call_args.kwargs["timeout"], 0)


if __name__ == "__main__":
    unittest.main()
