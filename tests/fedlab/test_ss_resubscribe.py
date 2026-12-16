"""Exercise the room subscription lab with simulated lists, timelines and history."""
import io
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import ssresubscribetest as lab


USER, ROOM = "@reader:test", "!room:test"
TIMELINES = ([9], range(10), [], [11], range(12), [], [12], [], [], [33], range(14, 34))
FILLED = [i for i, events in enumerate(TIMELINES) if events]


class Resubscribe(unittest.TestCase):
    def exercise(self, stage=None, change=None, *, slow=None):
        sent, syncs, pages = [], [], []
        elapsed = 0

        def call(method, path, body=None, token=None):
            nonlocal elapsed
            route = urlsplit(path)
            query = parse_qs(route.query)
            if route.path.endswith("/register"):
                return {"user_id": USER, "access_token": "reader"}
            self.assertEqual(token, "reader")
            if route.path.endswith("/createRoom"):
                return {"room_id": ROOM}
            if "/send/" in route.path:
                n = len(sent)
                self.assertEqual((method, body["body"]), ("PUT", f"m{n}"))
                event_id = "$9" if stage == "reuse" and n == 10 else f"${n}"
                sent.append({"type": "m.room.message", "event_id": event_id,
                             "sender": USER, "content": body.copy()})
                return {"event_id": event_id}
            if route.path.endswith("/sync"):
                index = len(syncs)
                self.assertEqual((method, body["lists"]["all"]["timeline_limit"]), ("POST", 1))
                if index == slow:
                    elapsed += 2
                sub = body["room_subscriptions"].get(ROOM, {})
                syncs.append((query.get("pos"), sub.get("timeline_limit"), len(sent), body["conn_id"]))
                timeline = [sent[n].copy() for n in TIMELINES[index]]
                room = {"timeline": timeline, "limited": index in (0, 3, 9, 10),
                        "initial": index == 0, "expanded_timeline": index in (1, 4, 10)}
                if timeline:
                    room["prev_batch"] = f"s{index}"
                reply = {"pos": f"p{index + 1}", "rooms": {}}
                if stage == index:
                    change(reply, room, timeline)
                if timeline:
                    reply["rooms"][ROOM] = room
                return reply
            pages.append((method, unquote(route.path), query))
            chunk = [dict(e, room_id=ROOM) for e in reversed(sent[:14])]
            chunk.append({"type": "m.room.name", "state_key": "", "content": {"name": "resubscribe"},
                          "event_id": "$name", "sender": USER, "room_id": ROOM})
            page = {"start": "s10", "chunk": chunk}
            if stage == "history":
                change(page, chunk)
            return page

        with redirect_stdout(io.StringIO()), patch.object(lab.time, "monotonic", lambda: elapsed):
            lab.run(call)
        return syncs, pages

    def test_one_connection_and_history_from_expanded_timeline(self):
        syncs, pages = self.exercise()
        positions, limits, counts, connections = zip(*syncs)
        self.assertEqual(len(set(connections)), 1)
        self.assertEqual(list(positions), [None] + [[f"p{i}"] for i in range(1, 11)])
        self.assertEqual(limits, (None, 20, None, None, 20, None, None, 20, None, None, 20))
        self.assertEqual(counts, (10, 10, 10, 12, 12, 12, 13, 13, 13, 34, 34))
        self.assertEqual(pages, [("GET", f"/_matrix/client/v3/rooms/{ROOM}/messages",
                                  {"dir": ["b"], "limit": ["20"], "from": ["s10"]})])
        for stage in (4, 10):
            with self.subTest(slow=stage), self.assertRaises(AssertionError):
                self.exercise(slow=stage)

    def test_identity_and_flags(self):
        changes = {
            "id": lambda r, room, events: events[0].update(event_id="$other"),
            "sender": lambda r, room, events: events[0].update(sender="@other:test"),
            "text": lambda r, room, events: events[0].update(content={"body": "wrong"}),
            "prev_batch": lambda r, room, events: room.pop("prev_batch"),
            "limited": lambda r, room, events: room.update(limited=not room["limited"]),
            "initial": lambda r, room, events: room.update(initial=not room["initial"]),
            "expanded": lambda r, room, events: room.update(expanded_timeline=not room["expanded_timeline"]),
        }
        for stage in FILLED:
            for name, change in changes.items():
                with self.subTest(stage=stage, case=name), self.assertRaises(AssertionError):
                    self.exercise(stage, change)
        with self.assertRaises(AssertionError):
            self.exercise("reuse")
        with self.assertRaises(AssertionError):
            self.exercise(4, lambda r, room, events: events[10].update(event_id="$9"))

    def test_no_replays_and_fresh_positions(self):
        for stage in (2, 5, 7, 8):
            with self.subTest(stage=stage), self.assertRaises(AssertionError):
                self.exercise(stage, lambda r, room, events: events.append(
                    {"type": "m.room.message", "event_id": "$9", "sender": USER, "content": {"body": "m9"}}))
        for stage, pos in ((0, ""), (4, "p4"), (7, "p1"), (10, "p10")):
            with self.subTest(stage=stage, pos=pos), self.assertRaises(AssertionError):
                self.exercise(stage, lambda r, room, events: r.update(pos=pos))

    def test_history_continues_before_the_oldest_expanded_message(self):
        changes = {
            "start": lambda page, events: page.update(start="s9"),
            "missing": lambda page, events: events.pop(0),
            "overlap": lambda page, events: events[0].update(event_id="$14"),
            "sender": lambda page, events: events[0].update(sender="@other:test"),
            "room": lambda page, events: events[0].update(room_id="!other:test"),
            "order": lambda page, events: events.reverse(),
            "duplicate": lambda page, events: events.append(events[0]),
            "oversized": lambda page, events: events.extend([events[-1]] * 6),
        }
        for name, change in changes.items():
            with self.subTest(case=name), self.assertRaises(AssertionError):
                self.exercise("history", change)


if __name__ == "__main__":
    unittest.main()
