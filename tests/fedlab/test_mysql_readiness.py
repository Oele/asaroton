"""Check the MySQL readiness deadline without running Docker or waiting."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import mysql_lab


CONTAINER = "a" * 64


class MysqlReadiness(unittest.TestCase):
    def setUp(self):
        work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.lab = mysql_lab.disposable_mysql(work)
        self.now = 0
        clock = self.enterContext(patch.object(mysql_lab, "time"))
        clock.monotonic.side_effect = lambda: self.now
        clock.sleep.side_effect = self.advance
        self.enterContext(patch.object(subprocess, "check_output", side_effect=self.output))
        self.enterContext(patch.object(subprocess, "run", side_effect=self.run_command))
        self.pid1 = []
        self.select = []
        self.timeouts = []
        self.removed = []
        self.addCleanup(self.assertEqual, self.removed, [CONTAINER])

    def advance(self, seconds):
        self.now += seconds

    def probe(self, command, timeout, replies):
        self.assertEqual(command[:4], ["docker", "exec", "-i", CONTAINER])
        self.assertTrue(replies, f"unexpected probe: {command}")
        self.timeouts.append(timeout)
        seconds, result = replies.pop(0)
        self.advance(seconds)
        if result is None:
            raise subprocess.TimeoutExpired(command, timeout)
        return result

    def output(self, command, *, text, timeout=None):
        if command[:2] == ["docker", "run"]:
            self.advance(30)  # Image startup precedes the readiness deadline.
            return CONTAINER + "\n"
        self.assertEqual(command[-2:], ["cat", "/proc/1/comm"])
        return self.probe(command, timeout, self.pid1)

    def run_command(self, command, *, timeout=None, **kwargs):
        if command[:2] == ["docker", "rm"]:
            self.removed.append(command[-1])
            return subprocess.CompletedProcess(command, 0)
        self.assertEqual(command[-2:], ["-e", "SELECT 1"])
        return subprocess.CompletedProcess(command, self.probe(command, timeout, self.select))

    def assert_timeout(self):
        with self.assertRaisesRegex(RuntimeError, "did not become ready in 120 seconds"), self.lab:
            self.fail("unexpectedly yielded a MySQL connection")

    def test_retries_share_time_across_both_probes_and_sleeps(self):
        self.pid1 = [(10, "bash"), (5, "mysqld"), (1, "mysqld")]
        self.select = [(2, 1), (100, 0)]
        with self.lab as db:
            self.assertEqual(db.prefix[-1], CONTAINER)
            self.assertEqual(self.removed, [])
        self.assertEqual(self.timeouts, [120, 109.5, 104.5, 102, 101])

    def test_pid1_timeout(self):
        self.pid1 = [(120, None)]
        self.assert_timeout()

    def test_select_timeout(self):
        self.pid1 = [(90, "mysqld")]
        self.select = [(30, None)]
        self.assert_timeout()

    def test_no_select_after_deadline(self):
        self.pid1 = [(120, "mysqld")]
        self.assert_timeout()

    def test_late_select_success_is_rejected(self):
        self.pid1 = [(110, "mysqld")]
        self.select = [(11, 0)]
        self.assert_timeout()

    def test_sleep_is_limited_to_remaining_time(self):
        self.pid1 = [(119.75, "bash")]
        self.assert_timeout()
        self.assertEqual(self.now, 150)


if __name__ == "__main__":
    unittest.main()
