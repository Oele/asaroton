"""Replay classic and sliding sync responses for the own-send unread count lab."""
import io
import json
import sys
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
with patch.dict(sys.modules, {"fedlab": Mock()}):
    import ownsendreadtest as lab


ADA, BO, ROOM = "@ada:test", "@bo:test", "!room:test"
SENDS = ("b1", "b2", "a1", "b3", "t1", "t2", "a2", "a3", "a4")
VIEWS = ("split", "total", "sliding")
# Main timeline, threads by root, whole room. Keep totals independent of the lab's calculation.
COUNTS = {
    ("b2", "ada"): ((2, 1), {}, (2, 1)),
    ("a1", "ada"): ((0, 0), {}, (0, 0)),
    ("a1", "bo"): ((1, 0), {}, (1, 0)),
    ("b3", "ada"): ((1, 0), {}, (1, 0)),
    ("b3", "bo"): ((0, 0), {}, (0, 0)),
    ("t1", "ada"): ((1, 0), {"$b3": (1, 1)}, (2, 1)),
    ("t2", "ada"): ((1, 0), {"$b3": (1, 1), "$b1": (1, 0)}, (3, 1)),
    ("a2", "ada"): ((0, 0), {"$b3": (1, 1), "$b1": (1, 0)}, (2, 1)),
    ("a3", "ada"): ((0, 0), {"$b1": (1, 0)}, (1, 0)),
    ("a4", "ada"): ((0, 0), {}, (0, 0)),
    ("a4", "bo"): ((1, 0), {"$b3": (1, 0), "$b1": (1, 0)}, (3, 0)),
}


def counts(pair):
    return {"notification_count": pair[0], "highlight_count": pair[1]}


class OwnSendRead(unittest.TestCase):
    def exercise(self, target=None, change=None, *, once=False):
        sends, reads = [], []

        def request(method, path, body=None, token=None):
            route = urlsplit(path)
            query = parse_qs(route.query)
            if method == "POST" and ("/join/" in path or route.path.endswith(("/join", "/createRoom"))):
                return 200, {"room_id": ROOM}
            if method == "PUT" and "/send/m.room.message/" in path:
                sends.append((token, body.get("m.mentions"), body.get("m.relates_to")))
                sent = {"event_id": "$" + SENDS[len(sends) - 1]}
                if target == "send" and len(sends) == 2:
                    change(sent)
                return 200, sent
            if not route.path.endswith("/sync") or query.get("timeout") != ["0"]:
                raise ValueError(path)
            if method == "POST":
                view = "sliding"
                if "pos" in query or next(iter(body["lists"].values()))["timeline_limit"] != 1:
                    raise ValueError("expected a fresh sliding sync with one event")
            elif method == "GET":
                view = "total"
                if "filter" in query:
                    if json.loads(query["filter"][0])["room"]["timeline"]["unread_thread_notifications"] is not True:
                        raise ValueError("expected per-thread counts")
                    view = "split"
            else:
                raise ValueError(method)

            last = SENDS[len(sends) - 1]
            main, threads, total = COUNTS[last, token]
            stage = (last, token, view)
            reads.append(stage)
            events = [{"event_id": "$" + key, "type": "m.room.message"} for key in SENDS[:len(sends)]]
            room = {"unread_notifications": counts(main if view == "split" else total)}
            if view == "sliding":
                room.update(counts(total), timeline=events[-1:])
                response = {"pos": str(len(reads)), "rooms": {ROOM: room}}
            else:
                room["timeline"] = {"events": events}
                if view == "split" and threads:
                    room["unread_thread_notifications"] = {k: counts(v) for k, v in threads.items()}
                response = {"rooms": {"join": {ROOM: room}}}
            if stage == target and (not once or reads.count(stage) == 1):
                change(room)
            return 200, response

        hs = SimpleNamespace(register=lambda name: (f"@{name}:test", name), req=request)
        with (patch.object(lab, "check", self.assertTrue), redirect_stdout(io.StringIO()),
              patch.object(lab, "wait_for", lambda cond, timeout: cond() or cond())):
            lab.scenario(hs, {})
        return sends, reads

    def test_sends_and_sync_requests(self):
        sends, reads = self.exercise()
        self.assertEqual(reads, [(event, user, view) for event, user in COUNTS for view in VIEWS])
        roots = {"t1": "$b3", "t2": "$b1", "a3": "$b3", "a4": "$b1"}
        for event, (token, mention, relation) in zip(SENDS, sends, strict=True):
            self.assertEqual(token, "ada" if event.startswith("a") else "bo")
            self.assertEqual(mention, {"user_ids": [ADA]} if event in ("b2", "t1") else None)
            root = roots.get(event)
            self.assertEqual(relation, {"rel_type": "m.thread", "event_id": root, "is_falling_back": True,
                                        "m.in_reply_to": {"event_id": root}} if root else None)

    def reject(self, target, change):
        with self.subTest(target=target), self.assertRaises(AssertionError):
            self.exercise(target, change)

    def test_counts_are_checked_even_at_zero(self):
        for event, user in COUNTS:
            for view in VIEWS:
                self.reject((event, user, view), lambda r: r["unread_notifications"].update(notification_count=99))
        for view in VIEWS:
            target = ("a4", "ada", view)
            self.reject(target, lambda r: r.pop("unread_notifications"))
            self.reject(target, lambda r: r["unread_notifications"].pop("highlight_count"))
            self.reject(target, lambda r: r["unread_notifications"].update(notification_count=False))
            self.reject(("t2", "ada", view), lambda r: r["unread_notifications"].update(highlight_count=7))
        self.reject(("a2", "ada", "sliding"), lambda r: r.update(notification_count=0))
        self.reject(("a2", "ada", "sliding"), lambda r: r.update(highlight_count=True))
        self.reject(("a4", "ada", "sliding"), lambda r: r.pop("highlight_count"))

    def test_threads_remain_independent(self):
        key = "unread_thread_notifications"
        self.reject(("b2", "ada", "split"), lambda r: r.update({key: {"$b1": counts((1, 0))}}))
        self.reject(("a2", "ada", "split"), lambda r: r[key].pop("$b1"))
        self.reject(("a2", "ada", "split"), lambda r: r[key]["$b3"].update(highlight_count=0))
        self.reject(("a3", "ada", "split"), lambda r: r[key].update({"$b3": r[key].pop("$b1")}))
        self.reject(("a4", "bo", "split"), lambda r: r[key]["$b1"].update(notification_count=True))
        self.reject(("a4", "bo", "total"), lambda r: r.update({key: {"$b1": counts((1, 0))}}))

    def test_missing_and_reused_send_ids(self):
        self.reject("send", lambda r: r.clear())
        self.reject("send", lambda r: r.update(event_id="$b1"))

    def test_stale_and_duplicate_events(self):
        for view in VIEWS:
            target = ("a2", "ada", view)

            def events(room):
                return room["timeline"] if view == "sliding" else room["timeline"]["events"]

            def stale(room):
                events(room).pop()
                room["unread_notifications"] = counts((99, 99))

            _, reads = self.exercise(target, stale, once=True)
            self.assertEqual(reads.count(target), 2)
            self.reject(target, lambda r: events(r).pop())
            self.reject(target, lambda r: events(r).append(events(r)[-1]))
            self.reject(target, lambda r: events(r).append({"event_id": "$unexpected"}))
            self.reject(target, lambda r: r.clear())

    def test_sending_does_not_publish_receipts(self):
        for user, sender in (("ada", ADA), ("bo", BO)):
            for kind in ("m.read", "m.read.private"):
                event = {"type": "m.receipt", "content": {"$a3": {kind: {sender: {"ts": 1}}}}}
                for view in ("split", "total"):
                    self.reject(("a4", user, view), lambda r: r.update(ephemeral={"events": [event]}))


if __name__ == "__main__":
    unittest.main()
