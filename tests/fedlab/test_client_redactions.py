"""Exercise the client endpoint lab with simulated redactions and message history."""
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import clientendpointstest as lab


ALICE, ROOM, TARGET = "@alice:test", "!room:test", "$message"
STAGES = ("send", "initial", "redact", "classic", "sliding", "messages")


class ClientRedactions(unittest.TestCase):
    def exercise(self, stage=None, change=None, *, version="12", redaction_id="$redaction"):
        calls = []
        original = {"type": "m.room.message", "sender": ALICE, "event_id": TARGET}

        def classic(events):
            return {"next_batch": "s1", "rooms": {"join": {ROOM: {"timeline": {"events": events}}}}}

        def reply(name, data):
            calls.append(name)
            return (500 if stage == name and change is None else 200), data

        def request(method, path, body, token):
            url = urlsplit(path)
            route = unquote(url.path)
            query = parse_qs(url.query)
            if "/send/m.room.message/" in route:
                self.assertEqual((method, token), ("PUT", "alice"))
                original["content"] = body.copy()
                return reply("send", {"event_id": TARGET})
            if "/redact/" in route:
                self.assertEqual((method, token), ("PUT", "alice"))
                self.assertIn(f"/rooms/{ROOM}/redact/{TARGET}/", route)
                return reply("redact", {"event_id": redaction_id})
            self.assertEqual(token, "bob")
            if method == "GET" and route.endswith("/sync") and "since" not in query:
                events = [original]
                if stage == "initial" and change:
                    change(events)
                return reply("initial", classic(events))

            redaction = {"type": "m.room.redaction", "sender": ALICE, "event_id": redaction_id,
                         "redacts": TARGET, "content": {"redacts": TARGET, "reason": "regret"}}
            because = deepcopy(redaction)
            target = {"type": "m.room.message", "sender": ALICE, "event_id": TARGET,
                      "content": {}, "unsigned": {"redacted_because": because}}
            if route.endswith("/messages"):
                self.assertEqual((method, query["dir"]), ("GET", ["b"]))
                events = [redaction, target]
                for event in events:
                    event["room_id"] = ROOM
                name, result = "messages", {"chunk": events}
            elif method == "POST" and route.endswith("/sync"):
                events = [target, redaction]
                name, result = "sliding", {"rooms": {ROOM: {"timeline": events}}}
            else:
                self.assertEqual((method, query["since"]), ("GET", ["s1"]))
                events = [redaction]
                name, result = "classic", classic(events)
            if name == stage and change:
                change(events, redaction, target, because)
            return reply(name, result)

        hs = Mock()
        hs.req.side_effect = request
        with patch.object(lab, "check", self.assertTrue):
            lab.check_redactions(hs, version, ROOM, ALICE, "alice", "bob")
        return tuple(calls)

    def test_both_room_versions_check_all_three_views(self):
        for version in ("10", "12"):
            with self.subTest(version=version):
                self.assertEqual(self.exercise(version=version), STAGES)

    def test_successful_body_with_error_status(self):
        for stage in STAGES:
            with self.subTest(stage=stage), self.assertRaises(AssertionError):
                self.exercise(stage)

    def test_redaction_has_its_own_id(self):
        with self.assertRaises(AssertionError):
            self.exercise(redaction_id=TARGET)

    def test_recipient_sees_the_original_before_redaction(self):
        changes = {
            "missing": list.clear,
            "id": lambda events: events[0].update(event_id="$other"),
            "sender": lambda events: events[0].update(sender="@other:test"),
            "content": lambda events: events[0].update(content={}),
        }
        for name, change in changes.items():
            with self.subTest(case=name), self.assertRaises(AssertionError):
                self.exercise("initial", change)

    def test_incremental_sync_does_not_replay_the_message(self):
        with self.assertRaises(AssertionError):
            self.exercise("classic", lambda events, r, t, b: events.append(t))

    def test_every_view_identifies_the_actual_redaction(self):
        changes = {
            "missing": lambda events, r, t, b: events.remove(r),
            "duplicate": lambda events, r, t, b: events.append(r.copy()),
            "id": lambda events, r, t, b: r.update(event_id="$other"),
            "sender": lambda events, r, t, b: r.update(sender="@other:test"),
            "type": lambda events, r, t, b: r.update(type="m.reaction"),
            "top level": lambda events, r, t, b: r.update(redacts="$other"),
            "content": lambda events, r, t, b: r["content"].update(redacts="$other"),
        }
        for stage in ("classic", "sliding", "messages"):
            for name, change in changes.items():
                with self.subTest(stage=stage, case=name), self.assertRaises(AssertionError):
                    self.exercise(stage, change)

    def test_history_has_only_one_empty_message_with_the_right_cause(self):
        changes = {
            "missing": lambda events, r, t, b: events.remove(t),
            "duplicate": lambda events, r, t, b: events.append(dict(t, content={"body": "original"})),
            "content": lambda events, r, t, b: t.update(content={"body": "original"}),
            "target id": lambda events, r, t, b: t.update(event_id="$other"),
            "target sender": lambda events, r, t, b: t.update(sender="@other:test"),
            "target type": lambda events, r, t, b: t.update(type="m.reaction"),
            "missing cause": lambda events, r, t, b: t.pop("unsigned"),
            "cause id": lambda events, r, t, b: b.update(event_id="$other"),
            "cause sender": lambda events, r, t, b: b.update(sender="@other:test"),
            "cause type": lambda events, r, t, b: b.update(type="m.reaction"),
            "cause top level": lambda events, r, t, b: b.update(redacts="$other"),
            "cause content": lambda events, r, t, b: b["content"].update(redacts="$other"),
        }
        for stage in ("sliding", "messages"):
            for name, change in changes.items():
                with self.subTest(stage=stage, case=name), self.assertRaises(AssertionError):
                    self.exercise(stage, change)


if __name__ == "__main__":
    unittest.main()
