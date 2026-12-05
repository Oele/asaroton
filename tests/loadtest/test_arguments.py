"""Verify that loadtest validates its workload before contacting the homeserver."""
import io
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
import loadtest


class WorkloadArguments(unittest.TestCase):
    def test_invalid_workloads_exit_before_registration(self):
        for option, value in (("--users", "0"), ("--users", "-1"), ("--threads", "0"),
                              ("--threads", "-1"), ("--messages", "-1"), ("--rooms", "-1"),
                              ("--rooms", "0")):
            argv = ["loadtest.py", option, value]
            if option == "--rooms":
                argv.extend(["--messages", "1"])
            with self.subTest(argv=argv), patch.object(sys, "argv", argv):
                stderr = io.StringIO()
                with patch.object(loadtest, "call") as call, redirect_stderr(stderr):
                    with self.assertRaises(SystemExit) as exited:
                        loadtest.main()
                self.assertEqual(exited.exception.code, 2)
                self.assertIn(option, stderr.getvalue().splitlines()[-1])
                call.assert_not_called()

    def test_zero_messages_with_and_without_rooms(self):
        for rooms in (0, 1):
            argv = ["loadtest.py", "--users", "1", "--rooms", str(rooms), "--messages", "0"]
            responses = [(200, {"user_id": "@alice:example.org", "access_token": "fixture"}, 0)]
            if rooms:
                responses.append((200, {"room_id": "!room:example.org"}, 0))
            responses.append((200, {"next_batch": "end"}, 0))
            with (self.subTest(rooms=rooms), patch.object(sys, "argv", argv),
                  patch.object(loadtest, "call", side_effect=responses), redirect_stdout(io.StringIO())):
                self.assertEqual(loadtest.main(), 0)


if __name__ == "__main__":
    unittest.main()
