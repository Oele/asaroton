"""Exercise the federation sender's typing burst and deadlines without delays or requests."""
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
        def send_event(*args):
            self.clock.time.return_value = 102
            return 101.9  # hs.message returns the response time.

        def send_device(*args):
            self.clock.time.return_value = 103
            return 200, {}

        self.clock.time.return_value = 101
        self.hs.message.side_effect = send_event
        self.hs.req.side_effect = send_device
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


class DeliveryDeadlines(unittest.TestCase):
    def test_fast_last_event_cannot_hide_a_late_first_event(self):
        sent = {f"ceiling {i}": 10 + 0.3 * i for i in range(5)}
        arrivals = [(body, 11.25) for body in sent]
        self.assertFalse(lab.delivered_on_time(sent, arrivals, 1.0))

    def test_duplicate_cannot_stand_in_for_missing_event(self):
        sent = {"first": 10, "second": 10.1}
        self.assertFalse(lab.delivered_on_time(sent, [("first", 10.2)], 1.0))
        self.assertFalse(lab.delivered_on_time(sent, [("first", 10.2), ("first", 10.3)], 1.0))
        self.assertTrue(lab.delivered_on_time(sent, [("second", 10.2), ("first", 10.3)], 1.0))

    def test_trailing_typing_update_does_not_change_event_latency(self):
        reqs = [{"t": 10.1, "body": {"pdus": [{"content": {"body": "prompt"}}]}},
                {"t": 12, "body": {"edus": [{"edu_type": "m.typing"}]}}]
        self.assertTrue(lab.delivered_on_time({"prompt": 10}, lab.event_arrivals(reqs), 0.5))

    def test_each_copy_counts_even_in_one_transaction(self):
        event = {"content": {"body": "prompt"}}
        device = {"edu_type": "m.direct_to_device",
                  "content": {"messages": {"@bob:remote": {"*": {"marker": "prompt"}}}}}
        reqs = [{"t": 10.1, "body": {"pdus": [event, event], "edus": [device, device]}}]
        for extract in (lab.event_arrivals, lab.device_arrivals):
            with self.subTest(extract=extract.__name__):
                arrivals = extract(reqs)
                self.assertEqual(arrivals, [("prompt", 10.1), ("prompt", 10.1)])
                self.assertFalse(lab.delivered_on_time({"prompt": 10}, arrivals, 0.5))

    def test_delivery_window(self):
        for arrival, ok in [(9.99, False), (10, True), (10.49, True), (10.5, False)]:
            with self.subTest(arrival=arrival):
                self.assertEqual(lab.delivered_on_time({"prompt": 10}, [("prompt", arrival)], 0.5), ok)


if __name__ == "__main__":
    unittest.main()
