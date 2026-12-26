#!/usr/bin/env python3
"""A change to global account data reaches the user's sliding sync, also when the connection
is being answered for another reason at that moment.

A client sets its ignore list and expects to see it in its own sync a moment later; until it
does, it goes on showing the ignored user's messages. The change must not fall between two
answers: an answer that is put together around the moment of the write either carries the
change, or leaves the connection at a position from which the next answer does.

Vic's device follows a sliding sync connection with the account data extension. Many times
over, Uma writes in a room they share and Vic sets a new ignore list a moment before or
after; every list has to arrive on the connection within a few seconds, in order.

Before that, on a server where nobody has set anything yet: a connection gets the push rules once,
on both endpoints, and its next request waits until they change (tracker #561).

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/ssaccountdatatest.py [--keep] [ROUNDS]
"""
import random, sys, threading, time, urllib.parse, uuid
from concurrent.futures import ThreadPoolExecutor

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"
ROUNDS = int(next((a for a in sys.argv[1:] if a.isdigit()), 150))
WITHIN = 5.0


def nothing_set(hs, token):
    """The push rules of a user without account data, on a server without any."""
    def sync(path, pos, timeout):
        body = {"conn_id": "rules", "extensions": {"account_data": {"enabled": True}}}
        if path == V4:
            body.update({"pos": pos, "timeout": timeout} if pos else {})
        began = time.monotonic()
        st, r = hs.req("POST", path + (f"?timeout={timeout}&pos={pos}" if pos and path == SLIDING else ""), body, token)
        assert st == 200, (st, r)
        return [e["type"] for e in r["extensions"].get("account_data", {}).get("global", [])], r["pos"], time.monotonic() - began

    at = {}
    for path in (SLIDING, V4):
        got, at[path], _ = sync(path, None, 0)
        check(got == ["m.push_rules"], f"{path}: a new connection gets the push rules ({got})")
        for n in (1, 2):
            got, at[path], took = sync(path, at[path], 1000)
            check(got == [] and took > 0.8, f"and request {n} after that waits, without them ({got}, {took:.2f} s)")
    st, r = hs.req("PUT", "/_matrix/client/v3/pushrules/global/override/.m.rule.master/enabled", {"enabled": True}, token)
    assert st == 200, r
    for path in (SLIDING, V4):
        got, at[path], _ = sync(path, at[path], 5000)
        check(got == ["m.push_rules"], f"{path}: a change of them comes ({got})")
        got, at[path], took = sync(path, at[path], 1000)
        check(got == [] and took > 0.8, f"and once ({got}, {took:.2f} s)")
    st, r = hs.req("PUT", "/_matrix/client/v3/pushrules/global/override/.m.rule.master/enabled", {"enabled": False}, token)
    assert st == 200, r


def run(hs, peers):
    q = urllib.parse.quote
    vic, v = hs.register("vic")
    uma, u = hs.register("uma")
    nothing_set(hs, v)
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"invite": [uma]}, v)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, u)
    assert st == 200, r
    body = {"conn_id": "main", "lists": {"all": {"ranges": [[0, 19]], "timeline_limit": 5, "required_state": []}},
            "extensions": {"account_data": {"enabled": True}, "receipts": {"enabled": True, "rooms": ["*"]}, "typing": {"enabled": True}}}

    arrived = {}        # ignored user ID -> when the connection carried it
    stop = threading.Event()

    def follow():
        pos = None
        while not stop.is_set():
            st, r = hs.req("POST", f"{SLIDING}?timeout=3000" + (f"&pos={pos}" if pos else ""), body, v)
            assert st == 200, r
            pos = r["pos"]
            for ev in r.get("extensions", {}).get("account_data", {}).get("global", []):
                if ev["type"] == "m.ignored_user_list":
                    for name in ev["content"].get("ignored_users", {}):
                        arrived.setdefault(name, time.monotonic())

    def message(n, delay):
        if stop.wait(delay):
            return
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}",
                       {"msgtype": "m.text", "body": str(n)}, u)
        assert st == 200 and r.get("event_id"), r
        return r["event_id"]

    rnd = random.Random(7)
    sent = set()
    late, lost = [], []
    with ThreadPoolExecutor(max_workers=2) as workers:
        follower = workers.submit(follow)
        try:
            time.sleep(0.5)
            for n in range(ROUNDS):
                if follower.done():
                    follower.result()
                name = f"@ignored{n}:example.org"
                # Vary the send by up to 150 ms either side of the account write.
                other = workers.submit(message, n, 0.15 - rnd.uniform(-0.15, 0.15))
                time.sleep(0.15)
                st, r = hs.req("PUT", f"/_matrix/client/v3/user/{q(vic)}/account_data/m.ignored_user_list", {"ignored_users": {name: {}}}, v)
                assert st == 200, r
                written = time.monotonic()
                sent.add(other.result())
                deadline = written + WITHIN
                while name not in arrived and time.monotonic() < deadline:
                    if follower.done():
                        follower.result()
                    time.sleep(0.02)
                if name not in arrived or arrived[name] > deadline:
                    lost.append(n)
                elif arrived[name] - written > 1.5:
                    late.append((n, round(arrived[name] - written, 1)))
        finally:
            stop.set()
        follower.result()
    check(len(sent) == ROUNDS, f"the room accepted {len(sent)} distinct messages in {ROUNDS} rounds")
    check(not lost, f"every one of {ROUNDS} ignore lists reaches the connection within {WITHIN:.0f} s ({len(lost)} did not: {lost[:8]})")
    check(not late, f"and none takes longer than a second and a half ({late[:8]})")


if __name__ == "__main__":
    run_lab(["mock"], run)
