#!/usr/bin/env python3
"""Changes of a room's tags at the same time are all kept.

The tags of a room are one piece of account data. A client that moves a room from the favourites to
the low priority rooms sets one tag and removes the other, often at once. On a throwaway server:

  * of twenty rounds in which one tag is set and another removed at the same time, each ends with
    the one and without the other;
  * twelve tags that are set at once are all there;
  * tags that are written as a whole (PUT and DELETE of `m.tag` as account data) while others are
    set end as if the changes had come one after another;
  * another user's tags, and those of another room, are left alone.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/tagtest.py [--keep]
"""
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote as q

from fedlab import check, run_lab

FAVOURITE, LOW = "m.favourite", "m.lowpriority"


def run(hs, _):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")

    def ok(method, path, body, token):
        st, r = hs.req(method, "/_matrix/client" + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    room, other = (ok("POST", "/v3/createRoom", {"preset": "public_chat"}, a)["room_id"] for _ in range(2))
    ok("POST", f"/v3/join/{q(room)}", {}, b)

    def base(user, where=None):
        return f"/v3/user/{q(user)}/rooms/{q(where or room)}"

    def tags(user, token, where=None):
        return ok("GET", base(user, where) + "/tags", None, token)["tags"]

    def put(tag, order=0.5):
        return "PUT", f"{base(alice)}/tags/{tag}", {"order": order}

    def delete(tag):
        return "DELETE", f"{base(alice)}/tags/{tag}", None

    ok("PUT", base(bob) + "/tags/u.bobs", {}, b)
    ok("PUT", base(alice, other) + "/tags/u.other", {}, a)
    with ThreadPoolExecutor(12) as pool:
        def at_once(*changes):
            list(pool.map(lambda change: ok(*change, a), changes))

        wrong = []
        at_once(put(FAVOURITE))
        for n in range(20):
            on, off = (LOW, FAVOURITE) if n % 2 == 0 else (FAVOURITE, LOW)
            at_once(put(on), delete(off))
            if (now := sorted(tags(alice, a))) != [on]:
                wrong.append((n, now))
                at_once(put(on))
                at_once(delete(off))
        check(not wrong, f"a room goes from one group to the other and back ({len(wrong)} of 20 went wrong, {wrong[:3]})")

        at_once(delete(FAVOURITE))
        names = [f"u.tag{n}" for n in range(12)]
        at_once(*(put(name) for name in names))
        now = sorted(tags(alice, a))
        check(now == sorted(names), f"tags that are set at once are all kept ({len(now)} of {len(names)})")

        # Whatever comes first: a tag that was there before the whole was written is gone after it.
        wrong = []
        for n in range(10):
            ok("PUT", base(alice) + "/account_data/m.tag", {"tags": {"u.before": {}}}, a)
            whole = ("PUT", base(alice) + "/account_data/m.tag", {"tags": {"u.whole": {}}})
            if n % 2:
                whole = ("DELETE", f"/unstable/org.matrix.msc3391/user/{q(alice)}/rooms/{q(room)}/account_data/m.tag", None)
            at_once(*(put(name) for name in names[:5]), whole, *(put(name) for name in names[5:10]))
            now = set(tags(alice, a))
            if "u.before" in now or (n % 2 == 0 and "u.whole" not in now):
                wrong.append((n, sorted(now)))
        check(not wrong, f"tags written as a whole are not undone by one that is set meanwhile ({len(wrong)} of 10 went wrong, {wrong[:2]})")
    theirs = tags(bob, b), tags(alice, a, other)
    check(theirs == ({"u.bobs": {}}, {"u.other": {}}), f"another user's tags and those of another room stay ({theirs})")


if __name__ == "__main__":
    run_lab([], run)
