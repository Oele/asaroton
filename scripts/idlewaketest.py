#!/usr/bin/env python3
"""A waiting sync is not woken by the device lists of people it shares no room with (#133).

A waiting `/sync` or sliding sync was woken by every device-list and presence change on the
server, recomputed, found nothing, and after 20 such wake-ups answered empty long before its
timeout. On a busy server an idle client so asked again and again for nothing.

Ada waits (classic sync, then sliding sync with the e2ee extension) with a 12 s timeout while
Ben, who shares no room with her, logs in and out 25 times (each logout removes a device, a
device-list change). Her request must last its timeout. Then Cara, who shares a room with Ada,
logs out a device while Ada waits: that must wake her at once, with Cara in `changed`.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/idlewaketest.py [--keep]
"""
import time
from concurrent.futures import ThreadPoolExecutor

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
WAIT_MS = 12000


def run(hs, peers):
    ada, a = hs.register("ada")
    ben, _ = hs.register("ben")
    cara, c = hs.register("cara")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"invite": [cara]}, a)
    assert st == 200, r
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{r['room_id']}/join", {}, c)
    assert st == 200, r

    def login_logout(name):
        st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": name}, "password": "pwpwpwpw"})
        assert st == 200, r
        st, r2 = hs.req("POST", "/_matrix/client/v3/logout", {}, r["access_token"])
        assert st == 200, r2

    def churn(name, times):
        time.sleep(1)
        first = time.monotonic()
        for _ in range(times):
            login_logout(name)
        return first, time.monotonic()

    def classic(since):
        st, r = hs.req("GET", f"/_matrix/client/v3/sync?since={since}&timeout={WAIT_MS}", None, a)
        assert st == 200, r
        return r

    def sliding(pos):
        body = {"conn_id": "idle", "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 1, "required_state": []}}, "extensions": {"e2ee": {"enabled": True}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout={WAIT_MS}" + (f"&pos={pos}" if pos else ""), body, a)
        assert st == 200, r
        return r

    def timed(call, arg, other, times):
        with ThreadPoolExecutor(max_workers=1) as pool:
            worker = pool.submit(churn, other, times)
            started = time.monotonic()
            r = call(arg)
            finished = time.monotonic()
            first, last = worker.result()
        # Ben's entire burst must exercise the wait. Cara's change can wake
        # sync before her logout response reaches the worker.
        if times > 1:
            check(started <= first and last <= finished,
                  f"all {times} device changes fit inside the sync wait "
                  f"({first - started:.2f} to {last - started:.2f} s of {finished - started:.2f} s)")
        else:
            check(started <= first <= finished, "the room mate's device change started while sync was waiting")
        return r, finished - started

    print("-- classic sync")
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, a)
    assert st == 200, r
    since = r["next_batch"]
    r, took = timed(classic, since, ben.split(":")[0][1:], 25)
    changed = r.get("device_lists", {}).get("changed", [])
    check(took > WAIT_MS / 1000 - 1 and ben not in changed, f"a stranger's 25 device changes leave the wait alone: {took:.1f} s, changed {changed}")
    since = r["next_batch"]
    r, took = timed(classic, since, cara.split(":")[0][1:], 1)
    changed = r.get("device_lists", {}).get("changed", [])
    check(took < 6 and cara in changed, f"a room mate's device change wakes it: {took:.1f} s, changed {changed}")

    print("-- sliding sync with the e2ee extension")
    pos = sliding(None)["pos"]
    r, took = timed(sliding, pos, ben.split(":")[0][1:], 25)
    changed = r.get("extensions", {}).get("e2ee", {}).get("device_lists", {}).get("changed", [])
    check(took > WAIT_MS / 1000 - 1 and ben not in changed, f"a stranger's 25 device changes leave the wait alone: {took:.1f} s, changed {changed}")
    r, took = timed(sliding, r["pos"], cara.split(":")[0][1:], 1)
    changed = r.get("extensions", {}).get("e2ee", {}).get("device_lists", {}).get("changed", [])
    check(took < 6 and cara in changed, f"a room mate's device change wakes it: {took:.1f} s, changed {changed}")


if __name__ == "__main__":
    run_lab(["mock"], run)
