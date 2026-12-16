"""Exercise the to-device lab with simulated pages, retries and acknowledgements."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import todevicetest as lab


ALICE, BOB = "@alice:test", "@bob:test"
LIMITS = {"classic": 100, "sliding": 64}


def marker(n):
    return {"type": "m.test.marker", "sender": ALICE, "content": {"n": n}}


class ToDevicePages(unittest.TestCase):
    def exercise(self, device=None, stage=None, change=None):
        requests = {name: [] for name in LIMITS}
        sent = []

        def request(method, path, body, token=None):
            route = urlsplit(path)
            query = parse_qs(route.query)
            if route.path.endswith("/login"):
                self.assertEqual((method, body["identifier"]["user"]), ("POST", BOB))
                return 200, {"access_token": "sliding"}
            if "/sendToDevice/" in route.path:
                self.assertEqual((method, token), ("PUT", "alice"))
                self.assertIn("/sendToDevice/m.test.marker/", route.path)
                self.assertTrue(all(requests.values()))
                self.assertEqual(body, {"messages": {BOB: {"*": {"n": len(sent)}}}})
                sent.append(route.path)
                return 200, {}

            index = len(requests[token])
            self.assertEqual(len(sent), 250 if index else 0)
            limit = LIMITS[token]
            if token == "classic":
                self.assertEqual((method, route.path), ("GET", "/_matrix/client/v3/sync"))
                since = query.get("since", [None])[0]
            else:
                self.assertEqual((method, route.path), ("POST", lab.SLIDING))
                self.assertEqual(query.get("pos"), [f"p{index}"] if index else None)
                ext = body["extensions"]["to_device"]
                self.assertEqual((ext["enabled"], ext["limit"]), (True, limit))
                since = ext.get("since")
            requests[token].append(since)

            # Reply by call number so a bad token cannot itself hide a bad page.
            pages = [("initial", 0), ("first", 0), ("retry", 0)]
            pages.extend(("next", n) for n in range(limit, 250, limit))
            pages.extend([("empty", 250), ("rewind", 250)])
            phase, start = pages[index]
            end = 0 if phase == "initial" else min(start + limit, 250)
            events = [marker(n) for n in range(start, end)]
            batch = {"next_batch": f"b{end}"}
            status = 200
            if (token, phase) == (device, stage):
                if change is None:
                    status = 500
                else:
                    change(events, batch)
            if token == "classic":
                return status, {**batch, "to_device": {"events": events}}
            return status, {"pos": f"p{index + 1}", "extensions": {"to_device": {**batch, "events": events}}}

        hs = Mock()
        hs.register.side_effect = [(ALICE, "alice"), (BOB, "classic")]
        hs.req = request
        with patch.object(lab, "check", self.assertTrue):
            lab.run(hs, {})
        self.assertEqual(len(set(sent)), 250)
        return requests

    def test_retry_before_ack_and_rewind_after_ack(self):
        self.assertEqual(self.exercise(), {
            "classic": [None, "b0", "b0", "b100", "b200", "b250", "b0"],
            "sliding": [None, "b0", "b0", "b64", "b128", "b192", "b250", "b0"],
        })
        for device in LIMITS:
            with self.subTest(device=device):
                requests = self.exercise(device, "retry", lambda e, b: b.update(next_batch="retry/+"))
                self.assertEqual(requests[device][3], "retry/+")

    def test_only_the_original_markers_from_alice(self):
        changes = {
            "wrong sender": lambda e, b: e[0].update(sender=BOB),
            "no sender": lambda e, b: e[0].pop("sender"),
            "wrong type": lambda e, b: e[0].update(type="m.other"),
            "extra event": lambda e, b: e.append({"type": "m.other", "sender": ALICE, "content": {}}),
            "extra field": lambda e, b: e[0]["content"].update(extra=True),
            "boolean": lambda e, b: e[0]["content"].update(n=False),
        }
        for device in LIMITS:
            for name, change in changes.items():
                with self.subTest(device=device, case=name), self.assertRaises(AssertionError):
                    self.exercise(device, "first", change)

    def test_delivery_boundaries(self):
        def duplicate(events, batch):
            events[:] = [marker(n) for n in range(len(events))]

        for device, limit in LIMITS.items():
            for stage, name, change in (
                ("initial", "unexpected", lambda e, b: e.append(marker(0))),
                ("first", "oversized", lambda e, b: e.append(marker(limit))),
                ("retry", "missing", lambda e, b: e.clear()),
                ("retry", "reordered", lambda e, b: e.reverse()),
                ("next", "missing", lambda e, b: e.clear()),
                ("next", "duplicate", duplicate),
                ("empty", "extra", lambda e, b: e.append(marker(249))),
                ("rewind", "replayed", lambda e, b: e.append(marker(0))),
            ):
                with self.subTest(device=device, stage=stage, case=name), self.assertRaises(AssertionError):
                    self.exercise(device, stage, change)

    def test_success_and_tokens_on_every_page(self):
        for device, limit in LIMITS.items():
            for stage in ("initial", "first", "retry", "next", "empty", "rewind"):
                with self.subTest(device=device, stage=stage, case="HTTP error"), self.assertRaises(AssertionError):
                    self.exercise(device, stage)
                with self.subTest(device=device, stage=stage, case="missing"), self.assertRaises(AssertionError):
                    self.exercise(device, stage, lambda e, b: b.clear())
            for bad in ("", "b0", f"b{limit}"):
                with self.subTest(device=device, token=bad), self.assertRaises(AssertionError):
                    self.exercise(device, "next", lambda e, b: b.update(next_batch=bad))
            with self.subTest(device=device, case="stuck retry"), self.assertRaises(AssertionError):
                self.exercise(device, "retry", lambda e, b: b.update(next_batch="b0"))


if __name__ == "__main__":
    unittest.main()
