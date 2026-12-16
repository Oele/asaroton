"""Exercise the sliding sync invitation lab with simulated client responses."""
import io
import sys
import unittest
from contextlib import redirect_stdout
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, unquote, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import ssinvitetest as lab


ALICE, BOB = "@alice:test", "@bob:test"
ROOM, DM = "!room:test", "!dm:test"
QUIET = (1, 2, 4, 6, 8, 9, 10)


def responses():
    create = {"type": "m.room.create", "sender": ALICE, "state_key": "", "content": {"room_version": "11"}}
    owner = {"type": "m.room.member", "sender": ALICE, "state_key": ALICE, "content": {"membership": "join"}}
    invite = {"type": "m.room.member", "sender": ALICE, "state_key": BOB, "content": {"membership": "invite"}}
    join = dict(owner, sender=BOB, state_key=BOB, event_id="$join")
    name = {"type": "m.room.name", "sender": ALICE, "state_key": "", "content": {"name": "after"}}
    old = dict(name, content={"name": "before"})
    before = {"type": "m.room.message", "sender": ALICE, "event_id": "$before",
              "content": {"msgtype": "m.text", "body": "said before the join"}}
    after = dict(before, event_id="$after", content={"msgtype": "m.text", "body": "said after"})
    history = [dict(create, event_id="$create"), dict(owner, event_id="$owner"), dict(old, event_id="$old"),
               dict(invite, event_id="$invite"), dict(name, event_id="$rename"), before]
    return {
        0: {"name": "before", "initial": True, "invite_state": [create, owner, old, invite]},
        3: {"name": "after", "invite_state": [create, owner, name, invite]},
        5: {"initial": True, "limited": True, "prev_batch": "join+page", "num_live": 1, "name": "after",
            "timeline": [join], "required_state": [history[0], history[4]]},
        "page": {"start": "join+page", "chunk": [dict(e, room_id=ROOM) for e in reversed(history)]},
        7: {"expanded_timeline": True, "limited": False, "prev_batch": "older", "num_live": 0,
            "timeline": history + [join], "required_state": []},
        11: {"timeline": [after], "limited": False, "num_live": 1, "prev_batch": "after"},
        12: {"heroes": [{"user_id": ALICE, "displayname": "alice"}]},
    }


class Invites(unittest.TestCase):
    def exercise(self, stage=None, change=None, *, early=None, position=None):
        rooms = responses()
        if stage == "both":
            change(rooms)
        syncs, pages = [], []
        elapsed = 0

        def call(method, path, body=None, token=None):
            nonlocal elapsed
            route = urlsplit(path)
            query = parse_qs(route.query)
            if route.path.endswith("/register"):
                return ({"user_id": ALICE, "access_token": "a"} if body["username"].startswith("alice")
                        else {"user_id": BOB, "access_token": "b"})
            if route.path.endswith("/createRoom"):
                self.assertEqual((token, body["invite"]), ("a", [BOB]))
                return {"room_id": DM if body.get("is_direct") else ROOM}
            if route.path.endswith("/join"):
                self.assertEqual(token, "b")
                return {"room_id": unquote(route.path.split("/")[-2])}
            if "/state/" in route.path:
                self.assertEqual((token, body), ("a", {"name": "after"}))
                return {"event_id": "$rename"}
            if "/send/" in route.path:
                self.assertEqual(token, "a")
                return {"event_id": {"said before the join": "$before", "said after": "$after"}[body["body"]]}
            if route.path.endswith("/messages"):
                pages.append((method, unquote(route.path), token, query))
                if stage == "page":
                    change(rooms["page"])
                return rooms["page"]
            i = len(syncs)
            self.assertEqual((method, token, body["conn_id"], query["timeout"]), ("POST", "b", "probe", ["2000"]))
            self.assertEqual(body["lists"]["all"]["timeline_limit"], 1)
            syncs.append((query.get("pos"), body.get("room_subscriptions", {}).get(ROOM, {}).get("timeline_limit")))
            if i in QUIET and i != early:
                elapsed += 2
            room = deepcopy(rooms.get(i, {}))
            if i == stage and position is None:
                change(room)
            return {"pos": position if i == stage and position is not None else f"p{i + 1}",
                    "rooms": {DM if i == 12 else ROOM: room} if room else {}}

        with patch.object(lab.time, "monotonic", lambda: elapsed), redirect_stdout(io.StringIO()):
            lab.run(call)
        return syncs, pages

    def reject(self, stage, changes):
        for case, change in changes.items():
            with self.subTest(stage=stage, case=case), self.assertRaises(AssertionError):
                self.exercise(stage, change)

    def test_one_invite_connection_then_a_fresh_list(self):
        syncs, pages = self.exercise()
        positions, limits = zip(*syncs)
        self.assertEqual(list(positions), [None] + [[f"p{i}"] for i in range(1, 12)] + [None])
        self.assertEqual(list(limits), [None] * 7 + [20, 20, None, 20, 20, None])
        self.assertEqual(pages, [("GET", f"/_matrix/client/v3/rooms/{ROOM}/messages", "b",
                                  {"dir": ["b"], "limit": ["50"], "from": ["join+page"]})])

    def test_invite_and_rename(self):
        for stage in (0, 3):
            self.reject(stage, {
                "empty": lambda r: r.update(invite_state=[]),
                "missing invite": lambda r: r["invite_state"].pop(),
                "inviter": lambda r: r["invite_state"][-1].update(sender=BOB),
                "invitee": lambda r: r["invite_state"][-1].update(state_key=ALICE),
                "membership": lambda r: r["invite_state"][-1].update(content={"membership": "join"}),
                "name": lambda r: r["invite_state"][-2].update(content={"name": "other"}),
                "summary": lambda r: r.update(name="other"),
                "timeline": lambda r: r.update(timeline=responses()[11]["timeline"]),
                "full state": lambda r: r.update(required_state=responses()[5]["required_state"]),
            })

    def test_join_and_room_state(self):
        self.reject(5, {
            "joiner": lambda r: r["timeline"][0].update(state_key=ALICE),
            "sender": lambda r: r["timeline"][0].update(sender=ALICE),
            "membership": lambda r: r["timeline"][0].update(content={"membership": "invite"}),
            "rename": lambda r: r["required_state"][1].update(event_id="$old"),
            "stale name": lambda r: r["required_state"][1].update(content={"name": "before"}),
            "creator": lambda r: r["required_state"][0].update(sender=BOB),
            "still invited": lambda r: r.update(invite_state=[]),
            "initial": lambda r: r.update(initial=False),
            "limited": lambda r: r.update(limited=False),
            "pagination": lambda r: r.pop("prev_batch"),
        })

    def test_history_and_live_events(self):
        self.reject("page", {"start": lambda r: r.update(start="wrong"),
                             "room": lambda r: r["chunk"][-1].update(room_id=DM),
                             "missing state": lambda r: r["chunk"].pop(1)})
        self.reject(7, {"create": lambda r: r["timeline"][0].update(event_id="$other"),
                        "join": lambda r: r["timeline"][-1].update(event_id="$other"),
                        "join sender": lambda r: r["timeline"][-1].update(sender=ALICE),
                        "state order": lambda r: r["timeline"].insert(2, r["timeline"].pop(3)),
                        "expanded": lambda r: r.update(expanded_timeline=False),
                        "history as live": lambda r: r.update(num_live=1)})
        for stage, key, index in (("page", "chunk", 0), (7, "timeline", -2), (11, "timeline", 0)):
            self.reject(stage, {
                "missing": lambda r: r[key].pop(index),
                "duplicate": lambda r: r[key].insert(index, r[key][index]),
                "event ID": lambda r: r[key][index].update(event_id="$other"),
                "sender": lambda r: r[key][index].update(sender=BOB),
                "body": lambda r: r[key][index].update(content={"body": "other"}),
            })
        self.reject(11, {"live": lambda r: r.update(num_live=0)})

    def test_both_history_paths_agree_but_reuse_an_event_id(self):
        def duplicate(rooms):
            rooms["page"]["chunk"][2]["event_id"] = "$old"
            rooms[7]["timeline"][3]["event_id"] = "$old"

        with self.assertRaises(AssertionError):
            self.exercise("both", duplicate)

    def test_quiet_polls_and_positions(self):
        for stage in QUIET:
            self.reject(stage, {"replay": lambda r: r.update(responses()[7])})
        for stage in (1, 2, 4, 6, 8):
            with self.subTest(early=stage), self.assertRaises(AssertionError):
                self.exercise(early=stage)
        for stage, pos in ((0, ""), (3, "p3"), (9, "p1")):
            with self.subTest(position=pos), self.assertRaises(AssertionError):
                self.exercise(stage, position=pos)

    def test_direct_room_names_the_other_member(self):
        self.reject(12, {"missing ID": lambda r: r["heroes"][0].pop("user_id"),
                         "self": lambda r: r["heroes"][0].update(user_id=BOB),
                         "wrong name": lambda r: r["heroes"][0].update(displayname="other"),
                         "old fields": lambda r: r["heroes"][0].update(avatar="mxc://test/a")})


if __name__ == "__main__":
    unittest.main()
