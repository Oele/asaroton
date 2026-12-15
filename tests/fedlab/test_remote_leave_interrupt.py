"""Check interruption and cleanup of the remote leave lab's child process."""
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import remoteleavetest


class RemoteLeaveInterrupt(unittest.TestCase):
    def setUp(self):
        self.ready = Path(self.enterContext(tempfile.TemporaryDirectory())) / "ready"

    def check_cleanup(self, child):
        # Inspect returncode before polling, since poll itself can reap the child.
        try:
            self.assertIsNotNone(child.returncode)
            self.assertTrue(child.stdout.closed)
            self.assertTrue(child.stderr.closed)
        finally:
            with child:
                if child.poll() is None:
                    child.kill()

    def invoke(self, script, ready, timeout=3):
        popen = subprocess.Popen

        def capture(*args, **kwargs):
            child = popen(*args, **kwargs)
            self.addCleanup(self.check_cleanup, child)
            return child

        command = [sys.executable, "-I", "-c", script, str(self.ready)]
        with patch.object(subprocess, "Popen", capture):
            started = time.monotonic()
            try:
                return remoteleavetest.run_interrupted(command, ready, timeout=timeout)
            finally:
                self.assertLess(time.monotonic() - started, timeout + 3)

    def test_child_never_ready(self):
        with self.assertRaises(subprocess.TimeoutExpired):
            self.invoke("import time; time.sleep(10)", lambda: False, timeout=0.1)

    def test_child_keeps_running_after_interrupt(self):
        script = """
import signal, sys, time
from pathlib import Path
ready = Path(sys.argv[1])
signal.signal(signal.SIGINT, lambda *_: ready.with_name("interrupted").touch())
ready.touch()
time.sleep(10)
"""
        with self.assertRaises(subprocess.TimeoutExpired):
            self.invoke(script, self.ready.exists, timeout=1.5)
        self.assertTrue(self.ready.with_name("interrupted").exists())

    def test_ready_callback_failure(self):
        def broken():
            raise RuntimeError("callback failed")

        with self.assertRaisesRegex(RuntimeError, "callback failed"):
            self.invoke("import time; time.sleep(10)", broken)

    def test_child_exits_before_ready(self):
        result = self.invoke("import sys; sys.exit(7)", lambda: False)
        self.assertEqual(result.returncode, 7)

    def test_both_pipes_are_drained_even_before_ready(self):
        script = """
import signal, sys, time
from pathlib import Path
def finish(*_):
    print("recorded")
    print("interrupted", file=sys.stderr)
    sys.exit(1)
signal.signal(signal.SIGINT, finish)
print("x" * 1048576, flush=True)
print("y" * 1048576, file=sys.stderr, flush=True)
Path(sys.argv[1]).touch()
time.sleep(10)
"""
        result = self.invoke(script, self.ready.exists)
        self.assertIsInstance(result, subprocess.CompletedProcess)
        self.assertEqual(result.returncode, 1)
        self.assertTrue(result.stdout == "x" * 1048576 + "\nrecorded\n")
        self.assertTrue(result.stderr == "y" * 1048576 + "\ninterrupted\n")


if __name__ == "__main__":
    unittest.main()
