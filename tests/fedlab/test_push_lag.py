"""Verify the gateway observations used by the push isolation lab."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import pushlagtest as lab


KEY, ROOM, SENDER = "key-of-bob", "!room:test", "@alice:test"
RETRY = ["$a", "$a", "$b", "$c"]


def deliveries(events):
    return [({
        "event_id": event, "room_id": ROOM, "sender": SENDER,
        "devices": [{"app_id": "test.lag", "pushkey": KEY, "data": {}}],
    }, float(i)) for i, event in enumerate(events)]


class GatewayBatch(unittest.TestCase):
    def accepted(self, calls, expected):
        results = []
        with patch.object(lab, "check", side_effect=lambda ok, message: results.append(ok)):
            lab.check_batch("Bob", calls, expected, KEY, ROOM, SENDER)
        self.assertTrue(results)
        return all(results)

    def test_only_the_expected_retry_is_allowed(self):
        once = ["$a", "$b", "$c"]
        self.assertTrue(self.accepted(deliveries(once), once))
        self.assertTrue(self.accepted(deliveries(RETRY), RETRY))
        self.assertFalse(self.accepted(deliveries(RETRY), once))
        self.assertFalse(self.accepted(deliveries(once), RETRY))

    def test_missing_extra_unexpected_or_reordered_calls(self):
        for events in ([], RETRY[:-1], RETRY + ["$c"], ["$a", "$a", "$x", "$c"], ["$a", "$b", "$a", "$c"]):
            with self.subTest(events=events):
                self.assertFalse(self.accepted(deliveries(events), RETRY))

    def test_retry_must_match_room_and_sender(self):
        for field in ("room_id", "sender"):
            with self.subTest(field=field):
                calls = deliveries(RETRY)
                calls[1][0][field] = "other"
                self.assertFalse(self.accepted(calls, RETRY))

    def test_retry_must_target_only_the_expected_device(self):
        device = {"app_id": "test.lag", "pushkey": KEY}
        other = dict(device, pushkey="key-of-carol")
        for devices in ([], [other], [dict(device, app_id="other")], [device, other]):
            with self.subTest(devices=devices):
                calls = deliveries(RETRY)
                calls[1][0]["devices"] = devices
                self.assertFalse(self.accepted(calls, RETRY))


if __name__ == "__main__":
    unittest.main()
