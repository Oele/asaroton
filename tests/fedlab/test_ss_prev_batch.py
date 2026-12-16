"""Exercise the sliding sync history lab with simulated messages and pages."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import ssprevbatchtest as lab


ADA, ROOM = "@ada:test", "!room:test"
STATE = {"type": "m.room.name", "state_key": "", "content": {"name": "Pages"},
         "event_id": "$name", "sender": ADA, "room_id": ROOM}


class SlidingSyncHistory(unittest.TestCase):
    def exercise(self, phase=None, change=None, *, reuse=False, overlap=False):
        sent, pages = [], []

        def reply(stage, data):
            if phase == stage:
                change(data)
            return data

        def request(method, path, body, token):
            if path.endswith("/createRoom"):
                return 200, {"room_id": ROOM}
            if "/send/" in path:
                event_id = "$2" if reuse and len(sent) == 2 else f"${len(sent) + 1}"
                sent.append({"event_id": event_id, "sender": ADA, "type": "m.room.message",
                             "content": body.copy()})
                return 200, {"event_id": event_id}

            query = parse_qs(urlsplit(path).query)
            if path.startswith(lab.SLIDING):
                initial = "pos" not in query
                events = [*sent, STATE] if initial else sent[3:]
                room = {"initial": initial, "limited": False,
                        "prev_batch": "s0" if initial else "s10",
                        "timeline": [e.copy() for e in events]}
                reply("initial" if initial else "incremental", room)
                return 200, {"pos": "p1" if initial else "p2", "rooms": {ROOM: room}}

            self.assertEqual(method, "GET")
            self.assertTrue(path.split("?")[0].endswith("/messages"))
            self.assertEqual(query["dir"], ["b"])
            start, limit = query["from"][0], int(query["limit"][0])
            pages.append((start, limit))
            stage, events = {
                ("s10", 20): ("full", [*sent[2::-1], STATE]),
                ("s10", 2): ("short", sent[2:0:-1]),
                ("s8", 20): ("next", [*sent[1::-1], STATE] if overlap else [sent[0], STATE]),
            }[start, limit]
            page = {"start": start, "end": "s8" if stage == "short" else "s0",
                    "chunk": [dict(e, room_id=ROOM) for e in events]}
            return 200, reply(stage, page)

        hs = Mock()
        hs.register.return_value = ADA, "access"
        hs.req.side_effect = request
        with patch.object(lab, "check", self.assertTrue):
            lab.run(hs, {})
        return pages

    def test_exact_history_in_one_page_and_across_boundary_with_state(self):
        self.assertEqual(self.exercise(), [("s10", 20), ("s10", 2), ("s8", 20)])

    def test_distinct_sends_require_distinct_ids(self):
        with self.assertRaises(AssertionError):
            self.exercise(reuse=True)

    def test_sync_must_return_the_sent_messages_in_order(self):
        with self.subTest(case="initial order"), self.assertRaises(AssertionError):
            self.exercise("initial", lambda r: r["timeline"].reverse())
        with self.subTest(case="limited"), self.assertRaises(AssertionError):
            self.exercise("incremental", lambda r: r.update(limited=True))
        changes = {
            "no token": lambda r: r.pop("prev_batch"),
            "empty": lambda r: r["timeline"].clear(),
            "id": lambda r: r["timeline"][0].update(event_id="$old"),
            "sender": lambda r: r["timeline"][0].update(sender="@other:test"),
            "body": lambda r: r["timeline"][0].update(content={"body": "wrong"}),
        }
        for stage in ("initial", "incremental"):
            for name, change in changes.items():
                with self.subTest(stage=stage, case=name), self.assertRaises(AssertionError):
                    self.exercise(stage, change)

    def test_history_must_match_the_original_sends(self):
        changes = {
            "order": lambda r: r["chunk"].reverse(),
            "missing": lambda r: r["chunk"].pop(0),
            "new id": lambda r: r["chunk"][0].update(event_id="$4"),
            "duplicate id": lambda r: r["chunk"][0].update(event_id="$2"),
            "no id": lambda r: r["chunk"][0].pop("event_id"),
            "sender": lambda r: r["chunk"][0].update(sender="@other:test"),
            "room": lambda r: r["chunk"][0].update(room_id="!other:test"),
            "body": lambda r: r["chunk"][0].update(content={"body": "wrong"}),
        }
        for name, change in changes.items():
            with self.subTest(case=name), self.assertRaises(AssertionError):
                self.exercise("full", change)

    def test_backward_pagination_must_advance_without_overlap_or_gaps(self):
        for stage in ("full", "short", "next"):
            with self.subTest(stage=stage, case="wrong start"), self.assertRaises(AssertionError):
                self.exercise(stage, lambda r: r.update(start="s99"))
        with self.subTest(case="overlap"), self.assertRaises(AssertionError):
            self.exercise(overlap=True)
        for stage, name, change in (
            ("short", "exceeds limit", lambda r: r["chunk"].append(STATE)),
            ("short", "no end", lambda r: r.pop("end")),
            ("short", "stuck", lambda r: r.update(end=r["start"])),
            ("short", "gap", lambda r: r["chunk"].pop()),
            ("next", "gap", lambda r: r["chunk"].pop(0)),
        ):
            with self.subTest(stage=stage, case=name), self.assertRaises(AssertionError):
                self.exercise(stage, change)


if __name__ == "__main__":
    unittest.main()
