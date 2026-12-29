#!/usr/bin/env python3
"""Simplified sliding sync: nothing of a room is lost while it is outside the list's window.

An app that comes back after a stop goes on from its old `pos` with a small window (the Rust SDK:
the first 20 rooms) and widens it afterwards. What happened to the other rooms meanwhile (read,
tagged or marked on another device) has to come when they are back in the window.

Alice has the rooms Top, Middle and Low in a list, on `org.matrix.simplified_msc3575`. Then:

  1. With only Top in the window, Alice reads Low, tags it and marks it unread on another device,
     and Bob reads there and types; answers go by. When the window is wide again, Low comes with
     all of that, once, and again to a retry of a lost answer. Middle, where nothing happened,
     comes with nothing.
  2. Bob stops typing and the tag goes while Low is out: Low comes back with both.
  3. The same over a restart of the server, with one change before it and one after.
  4. A room new to the connection gets all its account data, and a room it was only given
     outside the extensions' scope gets its first receipts and account data when it enters it.
  5. A room sent again with a longer timeline comes with the receipts on the older events.
  6. Ranges of a list that overlap give each room once. More than 100 lists, more than 100 ranges
     in a list, and a name of a list or a connection over 255 bytes are refused with 400.

With `--upgrade-from BINARY` the connection is made on a server of that (older) build: it goes on
after the change to this build, without the receipts of before it.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/sswindowtest.py [--keep] [--upgrade-from BINARY]
"""
import sys, urllib.parse, uuid

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
OLDER = sys.argv[sys.argv.index("--upgrade-from") + 1] if "--upgrade-from" in sys.argv else None
ALL = {"account_data": {"enabled": True}, "receipts": {"enabled": True}, "typing": {"enabled": True}}


def run(hs, peers):
    q = urllib.parse.quote
    if OLDER:
        hs.stop()
        hs.start(binary=OLDER)
    (alice, a), (bob, b) = hs.register("alice"), hs.register("bob")

    def ok(method, path, body, token):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def create(name):
        room = ok("POST", "/_matrix/client/v3/createRoom", {"name": name, "preset": "public_chat"}, a)["room_id"]
        ok("POST", f"/_matrix/client/v3/join/{q(room)}", {}, b)
        return room

    def send(room, text):
        path = f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}"
        return ok("PUT", path, {"msgtype": "m.text", "body": text}, b)["event_id"]

    def read(token, room, event):
        ok("POST", f"/_matrix/client/v3/rooms/{q(room)}/receipt/m.read/{q(event)}", {}, token)

    def tag(room, name, on=True):
        ok("PUT" if on else "DELETE", f"/_matrix/client/v3/user/{q(alice)}/rooms/{q(room)}/tags/{name}", {} if on else None, a)

    def mark_unread(room, unread):
        ok("PUT", f"/_matrix/client/v3/user/{q(alice)}/rooms/{q(room)}/account_data/m.marked_unread", {"unread": unread}, a)

    class Client:
        """One connection of Alice's, with one list and all three extensions."""

        def __init__(self, conn_id, extensions=ALL):
            self.conn_id, self.extensions, self.pos = conn_id, extensions, None

        def sync(self, last, subscribe=None, lost=False, limit=1):
            """An answer with the rooms 0 to `last` in the window; `lost`: it never arrives."""
            body = {"conn_id": self.conn_id, "extensions": self.extensions,
                    "lists": {"all": {"ranges": [[0, last]], "timeline_limit": limit, "required_state": []}}}
            if subscribe:
                body["room_subscriptions"] = subscribe
            r = ok("POST", f"{SLIDING}?timeout=0" + (f"&pos={q(self.pos)}" if self.pos else ""), body, a)
            if not lost:
                self.pos = r["pos"]
            return r

    def account(r, room):
        """{type: content} of the room's account data in an answer."""
        return {e["type"]: e["content"] for e in r["extensions"].get("account_data", {}).get("rooms", {}).get(room, [])}

    def tags(r, room):
        content = account(r, room).get("m.tag")
        return None if content is None else sorted(content.get("tags", {}))

    def readers(r, room):
        """{(event, reader)} of the room's receipts in an answer."""
        content = r["extensions"].get("receipts", {}).get("rooms", {}).get(room, {}).get("content", {})
        return {(event, user) for event, kinds in content.items() for users in kinds.values() for user in users}

    def typing(r, room):
        return r["extensions"].get("typing", {}).get("rooms", {}).get(room, {}).get("content", {}).get("user_ids")

    def nothing(r, room):
        return not account(r, room) and not readers(r, room) and typing(r, room) is None

    low, middle, top = create("Low"), create("Middle"), create("Top")
    # A receipt only goes forward: each is for a later message than the one before.
    first, second, third, last = (send(low, text) for text in ("first", "second", "third", "last"))
    in_middle = send(middle, "in the middle")
    send(top, "on top")
    read(b, low, first)
    read(b, middle, in_middle)
    tag(low, "u.old")

    app = Client("room-list")
    r = app.sync(2)
    check(set(r["rooms"]) == {low, middle, top}, "the app has the three rooms")
    check(tags(r, low) == ["u.old"], f"and Low's tag ({tags(r, low)})")
    r = app.sync(0)
    if OLDER:
        print("-- the server is replaced by this build")
        hs.stop()
        hs.start()
        taken = hs.log_lines("took back the sliding sync connections")[-1]
        check("connections=1" in taken.split(), f"it takes the connection back ({taken.strip()})")
        r = app.sync(0)
        check(nothing(r, low) and nothing(r, middle), "the first answer says nothing of the rooms outside the window")
        r = app.sync(2)
        check(not any(account(r, room) or readers(r, room) or typing(r, room) for room in (low, middle)),
              f"and the wide window brings nothing of before it ({sorted(readers(r, low) | readers(r, middle))}, {tags(r, low)})")
        check(typing(r, low) == [], "but that nobody types: who did was forgotten with the old server")
        app.sync(0)

    print("-- while Low is out of the window")
    read(a, low, second)
    read(b, low, second)
    tag(low, "u.new")
    mark_unread(low, True)
    hs.typing(b, low, bob, True)
    r = app.sync(0)
    check(nothing(r, low), "the answers say nothing of it")
    send(top, "something else")
    app.sync(0)
    for label, lost in (("Low is back", True), ("a lost answer is repeated", False)):
        r = app.sync(2, lost=lost)
        check(readers(r, low) == {(second, alice), (second, bob)}, f"{label}: with both receipts ({sorted(readers(r, low))})")
        check(tags(r, low) == ["u.new", "u.old"], f"{label}: with the new tag ({tags(r, low)})")
        check(account(r, low).get("m.marked_unread") == {"unread": True}, f"{label}: marked unread ({account(r, low).get('m.marked_unread')})")
        check(typing(r, low) == [bob], f"{label}: with who types ({typing(r, low)})")
        check(nothing(r, middle), f"{label}: Middle, where nothing happened, brings nothing")
    r = app.sync(2)
    check(nothing(r, low), "and only once")

    print("-- what ended while it was out")
    app.sync(0)
    hs.typing(b, low, bob, False)
    tag(low, "u.new", on=False)
    app.sync(0)
    app.sync(0)
    r = app.sync(2)
    check(typing(r, low) == [], f"Bob stopped typing ({typing(r, low)})")
    check(tags(r, low) == ["u.old"], f"the tag is gone ({tags(r, low)})")
    check(not readers(r, low), f"no receipt changed ({sorted(readers(r, low))})")
    check(typing(r, middle) is None, "nobody typed in Middle, and that is not told")

    print("-- over a restart")
    app.sync(0)
    on_top = send(top, "read by Alice")
    read(a, top, on_top)
    r = app.sync(0)
    check(readers(r, top) == {(on_top, alice)}, "a room in the window is up to date")
    tag(low, "u.before")
    app.sync(0)
    hs.stop()
    hs.start()
    read(b, low, third)
    app.sync(0)
    r = app.sync(2)
    check(tags(r, low) == ["u.before", "u.old"], f"the tag of before the restart comes ({tags(r, low)})")
    check(readers(r, low) == {(third, bob)}, f"and the receipt of after it ({sorted(readers(r, low))})")
    r = app.sync(2)
    check(nothing(r, low) and nothing(r, middle), "and only once")

    print("-- rooms that enter for the first time")
    narrow = Client("narrow")
    narrow.sync(0)
    tag(low, "u.unseen")
    r = narrow.sync(2)
    check(r["rooms"].get(low, {}).get("initial") is True and tags(r, low) == ["u.before", "u.old", "u.unseen"],
          f"a room new to the connection brings all its account data ({tags(r, low)})")
    read(b, low, last)
    subscription = {low: {"timeline_limit": 1, "required_state": []}}
    scope = {"enabled": True, "lists": []}
    scoped = Client("scoped", {"account_data": scope, "receipts": scope, "typing": scope})
    r = scoped.sync(2)
    check(low in r["rooms"] and nothing(r, low), "a room in a list that the extensions leave out brings nothing")
    r = scoped.sync(2)
    r = scoped.sync(2, subscribe=subscription)
    check(tags(r, low) == ["u.before", "u.old", "u.unseen"], f"entering their scope as a subscription, it brings its account data ({tags(r, low)})")
    check(readers(r, low) == {(second, alice)}, f"and how far Alice read ({sorted(readers(r, low))})")

    print("-- a longer timeline")
    list_only = Client("longer")
    list_only.sync(2)
    r = list_only.sync(2)
    check(nothing(r, low), "the list, with one event of Low, is up to date")
    r = list_only.sync(2, subscribe={low: {"timeline_limit": 20, "required_state": []}})
    shown = [e["event_id"] for e in r["rooms"].get(low, {}).get("timeline", [])]
    check(r["rooms"].get(low, {}).get("expanded_timeline") is True and first in shown, "the subscription sends the older events")
    check(readers(r, low) == {(second, alice), (last, bob)}, f"with the receipts on them ({sorted(readers(r, low))})")
    r = list_only.sync(2, subscribe={low: {"timeline_limit": 20, "required_state": []}})
    check(nothing(r, low), "and only once")

    print("-- what a request may ask")

    def window(ranges):
        return {"ranges": ranges, "timeline_limit": 1, "required_state": []}

    def ask(lists, conn_id="asks"):
        return hs.req("POST", f"{SLIDING}?timeout=0", {"conn_id": conn_id, "lists": lists}, a)

    st, r = ask({"all": window([[2, 2], [0, 1], [1, 2]]), "first": window([[0, 0], [0, 0]])})
    check(st == 200 and set(r["rooms"]) == {low, middle, top}, f"ranges that overlap cover the three rooms ({st})")
    check([r["lists"][name]["count"] for name in ("all", "first")] == [3, 3], f"each counted once ({r['lists']})")
    st, r = ask({"some": window([[0, 0], [2, 2]])})
    check(st == 200 and len(r["rooms"]) == 2, f"ranges apart leave out what is between them ({len(r['rooms'])} rooms)")
    for what, most, over in (
        ("lists", {f"l{n}": window([[0, 1]]) for n in range(100)}, {f"l{n}": window([[0, 1]]) for n in range(101)}),
        ("ranges", {"all": window([[n, n] for n in range(100)])}, {"all": window([[n, n] for n in range(101)])}),
        ("bytes of a name", {"x" * 255: window([[0, 1]])}, {"x" * 256: window([[0, 1]])}),
    ):
        st, r = ask(most)
        check(st == 200, f"the most {what} are taken ({st})")
        st, r = ask(over)
        check(st == 400 and r["errcode"] == "M_INVALID_PARAM", f"more {what} are not ({st}, {r.get('errcode')})")
    st, r = ask({}, conn_id="x" * 255)
    check(st == 200, f"a conn_id of 255 bytes is taken ({st})")
    st, r = ask({}, conn_id="x" * 256)
    check(st == 400 and r["errcode"] == "M_INVALID_PARAM", f"a longer one is not ({st}, {r.get('errcode')})")


if __name__ == "__main__":
    run_lab(["mock"], run)
