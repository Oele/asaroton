"""Exercise requests across a restart without systemd or network sockets."""
import sys
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fdstoretest as lab


class RestartRequests(unittest.TestCase):
    def setUp(self):
        self.started = threading.Event()
        self.pending = threading.Event()
        self.command = Mock(returncode=0, stderr="")
        self.systemctl = Mock(side_effect=self.restart)
        self.probes = Mock(side_effect=self.probe)
        self.wait_for = Mock(return_value=True)
        self.enterContext(patch.multiple(lab, time=Mock(), systemctl=self.systemctl,
                                         wait_for=self.wait_for, answered=self.probes))

    def restart(self, action, unit):
        self.started.set()
        self.assertTrue(self.pending.wait(3))
        return self.command

    def probe(self, url):
        if self.started.is_set():
            self.pending.set()
        return True

    def measure(self):
        return lab.restart_under_load(Mock(url="http://lab"), "lab.service")

    def test_refusal_after_readiness_is_counted(self):
        ready = threading.Event()
        lock = threading.Lock()

        def delayed(url):
            with lock:
                if not self.started.is_set() or self.pending.is_set():
                    return True
                self.pending.set()
            self.assertTrue(ready.wait(3))
            return False

        def healthy(*args):
            ready.set()
            return True

        self.probes.side_effect = delayed
        self.wait_for.side_effect = healthy
        ok, refused = self.measure()
        self.systemctl.assert_called_once_with("restart", "lab.service")
        self.assertEqual(refused, 1)
        self.assertEqual(ok + refused, self.probes.call_count)

    def test_probe_error_reaches_caller(self):
        error = ValueError("invalid response")

        def broken(url):
            self.probe(url)
            raise error

        self.probes.side_effect = broken
        with self.assertRaises(ValueError) as raised:
            self.measure()
        self.assertIs(raised.exception, error)

    def test_failed_restart_reports_stderr(self):
        self.command.returncode = 1
        self.command.stderr = "restart rejected"
        with self.assertRaisesRegex(AssertionError, "restart rejected"):
            self.measure()

    def test_readiness_failure(self):
        self.wait_for.return_value = False
        with self.assertRaisesRegex(AssertionError, "did not become ready"):
            self.measure()
        self.wait_for.assert_called_once()

    def test_restart_without_concurrent_requests(self):
        # Complete each task before the next one can be submitted.
        submit = ThreadPoolExecutor.submit

        def serial(pool, fn, *args, **kwargs):
            future = submit(pool, fn, *args, **kwargs)
            future.result(timeout=3)
            return future

        self.systemctl.side_effect = None
        self.systemctl.return_value = self.command
        with patch.object(ThreadPoolExecutor, "submit", serial), self.assertRaisesRegex(
                AssertionError, "no requests started during the restart"):
            self.measure()
        self.systemctl.assert_called_once_with("restart", "lab.service")


if __name__ == "__main__":
    unittest.main()
