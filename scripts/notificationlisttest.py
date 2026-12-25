#!/usr/bin/env python3
"""GET /notifications: the events a user was notified about, newest first.

A client shows them as a list ("Notifications" in Element Web). Asaroton did not have it. The lab: a
homeserver with three users.

  * messages of others in all rooms of the user, in the order of the server, with the actions of the
    push rule and the time; not their own, not what was redacted, not of an ignored user, not from
    before they joined, not of a room they left or muted;
  * `only=highlight` gives the mentions;
  * `read` follows the read receipts, of the room and of a thread;
  * `limit` and `from` page through all of it without a gap or a repeat, also over many events
    that do not notify; the list ends where the user came to their rooms;
  * a wrong `from` is refused.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/notificationlisttest.py [--keep]     (--keep leaves the work directory and database)
"""
import time
import urllib.parse

from fedlab import check, run_lab

API = "/_matrix/client/v3"
q = lambda s: urllib.parse.quote(s, safe="")


def scenario(hs, _peers):
    ann, a = hs.register("ann")
    bob, b = hs.register("bob")
    cas, c = hs.register("cas")
    count = iter(range(100000))

    def ok(method, path, body, token):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def say(room, token, text, **more):
        return ok("PUT", f"/rooms/{q(room)}/send/m.room.message/{next(count)}", {"msgtype": "m.text", "body": text, **more}, token)["event_id"]

    def listed(**args):
        return ok("GET", "/notifications?" + urllib.parse.urlencode(args), None, a)

    texts = lambda r: [n["event"]["content"].get("body") for n in r["notifications"]]

    def pages(**args):
        """Every page after another: the texts, and how many pages there were."""
        out, token, n = [], None, 0
        while True:
            r = listed(**args, **({"from": token} if token else {}))
            out += texts(r)
            n += 1
            token = r.get("next_token")
            if not token or n > 60:
                return out, n

    check(listed() == {"notifications": []}, "nothing yet")
    rooms = [ok("POST", "/createRoom", {"preset": "public_chat", "name": f"Room {n}"}, b)["room_id"] for n in range(3)]
    say(rooms[0], b, "before ann came")
    for room in rooms:
        for token in (a, c):
            ok("POST", f"/join/{q(room)}", {}, token)
    for n in range(9):
        say(rooms[n % 3], b, f"message {n}")
    say(rooms[0], a, "her own")
    mention = {"m.mentions": {"user_ids": [ann]}}
    say(rooms[1], b, "ann: look", **mention)
    gone = say(rooms[2], b, "a mistake")
    ok("PUT", f"/rooms/{q(rooms[2])}/redact/{q(gone)}/{next(count)}", {}, b)
    say(rooms[2], c, "from cas")

    print("-- the list")
    r = listed()
    expected = ["from cas", "ann: look"] + [f"message {n}" for n in range(8, -1, -1)]
    check(texts(r) == expected and "next_token" not in r, f"messages of others since she came, newest first ({texts(r)})")
    first, second = r["notifications"][:2]
    check(first["room_id"] == rooms[2] and first["event"]["sender"] == cas and abs(first["ts"] - time.time() * 1000) < 60000 and first["read"] is False and "notify" in first["actions"],
          f"with room, sender, time and actions ({first['room_id']}, {first['ts']}, {first['actions']})")
    check({"set_tweak": "highlight"} in second["actions"] or {"set_tweak": "highlight", "value": True} in second["actions"], f"a mention is highlighted ({second['actions']})")
    check(texts(listed(only="highlight")) == ["ann: look"], "only=highlight gives the mention alone")

    print("-- what was read")
    read = lambda: [n["event"]["content"]["body"] for n in listed()["notifications"] if n["read"]]
    target = [n for n in r["notifications"] if n["event"]["content"]["body"] == "message 3"][0]["event"]["event_id"]
    ok("POST", f"/rooms/{q(rooms[0])}/receipt/m.read/{q(target)}", {}, a)
    check(read() == ["message 3", "message 0"], f"up to the receipt in that room ({read()})")
    root = say(rooms[1], b, "a thread")
    in_thread = say(rooms[1], b, "in the thread", **{"m.relates_to": {"rel_type": "m.thread", "event_id": root}})
    ok("POST", f"/rooms/{q(rooms[1])}/receipt/m.read/{q(in_thread)}", {"thread_id": root}, a)
    check(read() == ["in the thread", "message 3", "message 0"], f"a receipt for a thread counts there alone ({read()})")

    print("-- pages")
    whole = texts(listed())
    check(whole == ["in the thread", "a thread"] + expected, f"all of it on one page ({len(whole)})")
    for limit in (1, 4, 13):
        found, n = pages(limit=limit)
        check(found == whole, f"the same with {limit} at a time, in {n} pages")
    for token in ("x", "-5", "0", "s1_2"):
        st, r = hs.req("GET", f"{API}/notifications?from={token}", None, a)
        check((st, r.get("errcode")) == (400, "M_INVALID_PARAM"), f"from={token} is refused ({st}, {r})")

    print("-- what does not notify")
    ok("PUT", f"/user/{q(ann)}/account_data/m.ignored_user_list", {"ignored_users": {cas: {}}}, a)
    check("from cas" not in texts(listed()), "an ignored user")
    ok("PUT", f"/user/{q(ann)}/account_data/m.ignored_user_list", {"ignored_users": {}}, a)
    ok("PUT", f"/pushrules/global/override/{q(rooms[0])}", {"conditions": [{"kind": "event_match", "key": "room_id", "pattern": rooms[0]}], "actions": []}, a)
    got = texts(listed())
    check("message 0" not in got and "message 1" in got, f"a room she muted ({got})")
    ok("POST", f"/rooms/{q(rooms[2])}/leave", {}, a)
    got = texts(listed())
    check("message 2" not in got and "message 1" in got, f"a room she left ({got})")
    print("   2300 messages in the muted room")
    for n in range(2300):
        hs.req("PUT", f"{API}/rooms/{q(rooms[0])}/send/m.room.message/{next(count)}", {"msgtype": "m.text", "body": f"noise {n}"}, b)
    started = time.time()
    found, n = pages(limit=5)
    took = time.time() - started
    check(found == got and 2 < n < 10, f"the rest is still found behind them, in {n} pages and {took:.1f} s ({found})")
    dee, d = hs.register("dee")
    ok("POST", f"/join/{q(rooms[0])}", {}, d)
    say(rooms[0], b, "hello dee")
    r = ok("GET", "/notifications", None, d)
    check(texts(r) == ["hello dee"] and "next_token" not in r, f"who came after them gets what was said since, and need not go on through the rest ({texts(r)}, {r.get('next_token')})")


if __name__ == "__main__":
    run_lab([], scenario)
