"""Exercise sliding sync recovery with a simulated orderly restart and crash."""
import os
import sys
import unittest
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import ssrestarttest as lab


ALICE, BOB, ROOM = "@alice:test", "@bob:test", "!room:test"
STAGES = ("initial", "typing", "resumed", "quiet", "crash", "fresh", "continued")


class FakeHS:
    work = "/lab"

    def __init__(self, stage, change):
        self.stage, self.change = stage, change
        self.positions, self.sent = [], []
        self.saved = {}
        self.starts = 0
        self.typing = Mock()
        self.proc = Mock()

    def register(self, name):
        return f"@{name}:test", name

    def stop(self):
        for name in (lab.FILE, lab.PRESENCE_FILE):
            if self.stage == "missing" and name == self.change:
                continue
            mode = 0o644 if self.stage == "readable" and name == self.change else 0o600
            self.saved[os.path.join(self.work, "data", name)] = mode

    def start(self):
        self.starts += 1
        self.saved.clear()
        self.proc = Mock()
        if self.starts == 1:
            self.restored = self.proc
            if self.stage == "leftover":
                self.saved[os.path.join(self.work, "data", self.change)] = 0o600

    def log_lines(self, needle):
        key, value = ("users", 2) if "presence" in needle else ("connections", 1)
        if self.stage == key:
            value = self.change
        return [f"INFO server: {needle} of the previous process {key}={value}\n"]

    def req(self, method, path, body, token):
        if path.endswith("/createRoom"):
            return 200, {"room_id": ROOM}
        if "/join/" in path or ("/presence/" in path and method == "PUT"):
            return 200, {}
        if "/presence/" in path:
            if self.starts == 1:
                return 200, {"status_msg": "on leave", "presence": "online"}
            return self.change if self.stage == "presence" else (200, {"presence": "offline"})
        if "/send/" in path:
            event_id = f"${len(self.sent) + 1}"
            if self.stage == "reuse" and self.sent:
                event_id = "$1"
            self.sent.append({"type": "m.room.message", "event_id": event_id,
                              "sender": f"@{token}:test", "content": body.copy()})
            return 200, {"event_id": event_id}

        if method != "POST" or path != lab.V4 or body.get("timeout") != 0:
            raise ValueError(path)
        stage = STAGES[len(self.positions)]
        self.positions.append(body.get("pos"))
        if stage == "crash":
            return self.change if self.stage == stage else (400, {"errcode": "M_UNKNOWN_POS"})
        events = [] if stage in ("typing", "quiet") else deepcopy(self.sent)
        room = {"timeline": events}
        if stage in ("initial", "fresh"):
            room["initial"] = True
        elif events:
            events[:] = events[-1:]
        reply = {"pos": f"p{len(self.positions)}", "rooms": {ROOM: room}}
        if stage in ("typing", "resumed"):
            users = [BOB] if stage == "typing" else []
            reply["extensions"] = {"typing": {"rooms": {ROOM: {"user_ids": users}}}}
        if self.stage == stage:
            self.change(reply, room, events, self.sent)
        return 200, reply


class SlidingSyncRestart(unittest.TestCase):
    def exercise(self, stage=None, change=None):
        hs = FakeHS(stage, change)
        paths = SimpleNamespace(join=os.path.join, exists=hs.saved.__contains__)
        fs = SimpleNamespace(path=paths, stat=lambda path: SimpleNamespace(st_mode=hs.saved[path]))
        with patch.object(lab, "os", fs), patch.object(lab, "check", self.assertTrue):
            lab.run(hs, {})
        return hs

    def test_resume_then_reconnect(self):
        hs = self.exercise()
        hs.restored.kill.assert_called_once_with()
        hs.restored.wait.assert_called_once_with()
        self.assertEqual(hs.positions, [None, "p1", "p2", "p3", "p4", None, "p6"])
        self.assertEqual([(e["sender"], e["content"]["body"]) for e in hs.sent],
                         [(ALICE, "before"), (BOB, "after"), (BOB, "reconnected")])

    def test_snapshot_lifetime_and_permissions(self):
        for name in (lab.FILE, lab.PRESENCE_FILE):
            for fault in ("missing", "readable", "leftover"):
                with self.subTest(snapshot=name, fault=fault), self.assertRaises(AssertionError):
                    self.exercise(fault, name)

    def test_message_identity(self):
        changes = {
            "missing": lambda r, room, events, sent: events.clear(),
            "id": lambda r, room, events, sent: events[0].update(event_id="$wrong"),
            "sender": lambda r, room, events, sent: events[0].update(sender="@other:test"),
            "type": lambda r, room, events, sent: events[0].update(type="m.reaction"),
            "body": lambda r, room, events, sent: events[0]["content"].update(body="wrong"),
            "initial": lambda r, room, events, sent: room.update(initial=not room.get("initial")),
        }
        for stage in ("initial", "resumed", "fresh", "continued"):
            for name, change in changes.items():
                with self.subTest(stage=stage, case=name), self.assertRaises(AssertionError):
                    self.exercise(stage, change)
        with self.assertRaises(AssertionError):
            self.exercise("reuse")

    def test_no_replays_and_complete_recovery(self):
        for stage in ("typing", "resumed", "quiet", "continued"):
            with self.subTest(stage=stage), self.assertRaises(AssertionError):
                self.exercise(stage, lambda r, room, events, sent: events.append(sent[0]))
        with self.assertRaises(AssertionError):
            self.exercise("fresh", lambda r, room, events, sent: events.reverse())

    def test_typing_is_cleared_once_on_resume(self):
        for stage, users in (("typing", []), ("resumed", [BOB]), ("quiet", [])):
            with self.subTest(stage=stage), self.assertRaises(AssertionError):
                self.exercise(stage, lambda r, room, events, sent:
                              r.update(extensions={"typing": {"rooms": {ROOM: {"user_ids": users}}}}))

    def test_positions(self):
        for index, stage in enumerate(STAGES):
            if stage != "crash":
                with self.subTest(stage=stage), self.assertRaises(AssertionError):
                    self.exercise(stage, lambda r, room, events, sent: r.update(pos=""))
            if stage in ("typing", "resumed", "quiet", "continued"):
                with self.subTest(repeated=stage), self.assertRaises(AssertionError):
                    self.exercise(stage, lambda r, room, events, sent: r.update(pos=f"p{index}"))

    def test_restart_counts_and_crash_responses(self):
        for stage, change in (
            ("users", 0), ("connections", 10),
            ("crash", (400, {"errcode": "M_UNKNOWN"})),
            ("presence", (500, {})), ("presence", (200, {})),
            ("presence", (200, {"presence": "online"})),
            ("presence", (200, {"presence": "offline", "status_msg": "on leave"})),
        ):
            with self.subTest(stage=stage, reply=change), self.assertRaises(AssertionError):
                self.exercise(stage, change)


if __name__ == "__main__":
    unittest.main()
