"""Exercise the federation sender's typing burst without delays or requests."""
import sys
import unittest
from pathlib import Path
from unittest.mock import ANY, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"nacl.signing": Mock()}):
    import fedsendertest as lab


class TypingBurst(unittest.TestCase):
    def setUp(self):
        self.clock = self.enterContext(patch.object(lab, "time"))
        self.clock.time.return_value = 102
        self.storm = Mock(return_value=[1, 2.5, 4])
        self.hs = Mock()
        self.hs.message.return_value = 101
        self.hs.req.return_value = (200, {})

    def send(self):
        self.clock.monotonic.side_effect = [2, 2.1, 2.9, 3]
        with patch.object(lab, "typing_storm", self.storm):
            return lab.send_during_typing(self.hs, "token", "!room", "@alice:local", "@bob:remote")

    def test_odd_number_of_changes_ends_with_a_stop(self):
        def advance(seconds):
            self.clock.monotonic.return_value += seconds

        self.clock.monotonic.return_value = 10
        self.clock.time.side_effect = AssertionError("expected a monotonic clock")
        self.clock.sleep.side_effect = advance
        times = lab.typing_storm(self.hs, "token", "!room", "@alice:local", 3, 1)
        self.assertEqual(times, [10, 11, 12, 13])
        states = [call.args[-1] for call in self.hs.typing.call_args_list]
        self.assertEqual(states, [True, False, True, False])

    def test_burst_spans_both_sends(self):
        self.assertEqual(self.send(), (101, 102))
        self.hs.message.assert_called_once_with("token", "!room", "prompt")
        payload = {"messages": {"@bob:remote": {"*": {"marker": "prompt"}}}}
        self.hs.req.assert_called_once_with("PUT", ANY, payload, "token")

    def test_changes_required_before_between_and_after(self):
        for changes in ([], [2.5, 4], [1, 4], [1, 2.05, 2.95, 4], [1, 2.5]):
            with self.subTest(changes=changes), self.assertRaises(AssertionError):
                self.storm.return_value = changes
                self.send()

    def test_worker_error_reaches_caller(self):
        error = ConnectionResetError("typing request failed")
        self.storm.side_effect = error
        with self.assertRaises(ConnectionResetError) as raised:
            self.send()
        self.assertIs(raised.exception, error)

    def test_failed_to_device_request(self):
        self.hs.req.return_value = (500, {})
        with self.assertRaises(AssertionError):
            self.send()


if __name__ == "__main__":
    unittest.main()
