#!/usr/bin/env python3
"""Forgetting a room needs a room left (tracker #116).

`POST /rooms/{roomId}/forget` is refused (400) while the membership is `join`, `invite` or
`knock`: forgetting an invite or a knock would hide it from every client while it stays open
for the other side. After rejecting the invite or withdrawing the knock it works, and the
invite is visible in /sync until then.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/forgettest.py
"""
import json, urllib.parse

from fedlab import check, run_lab

q = lambda s: urllib.parse.quote(s, safe="")


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")

    def forget(token, room):
        return hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/forget", {}, token)

    def leave(token, room):
        return hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/leave", {}, token)

    print("-- an invite")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "invite": [bob]}, a)
    room = r["room_id"]
    st, r = forget(b, room)
    check(st == 400 and "invite" in r.get("error", "").lower(), f"forgetting a pending invite is refused ({st}, {r})")
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, b)
    check(room in r.get("rooms", {}).get("invite", {}), "the invite is still in /sync")
    body = {"conn_id": "f", "lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 1, "required_state": []}}}
    st, r = hs.req("POST", "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=0", body, b)
    check(room in r.get("rooms", {}), "and in sliding sync")
    st, r = leave(b, room)
    check(st == 200, f"Bob rejects the invite ({st})")
    st, r = forget(b, room)
    check(st == 200, f"then forgetting works ({st}, {r})")

    print("-- a knock")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "room_version": "11",
                    "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, a)
    kroom = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/knock/{q(kroom)}", {"reason": "let me in"}, c)
    check(st == 200, f"Carol knocks ({st}, {r})")
    st, r = forget(c, kroom)
    check(st == 400 and "knock" in r.get("error", "").lower(), f"forgetting an open knock is refused ({st}, {r})")
    st, r = leave(c, kroom)
    check(st == 200, f"Carol withdraws the knock ({st})")
    st, r = forget(c, kroom)
    check(st == 200, f"then forgetting works ({st}, {r})")

    print("-- joined and never-seen rooms, as before")
    st, r = forget(a, room)
    check(st == 400, f"forgetting a joined room is refused ({st})")
    st, r = forget(c, room)
    check(st == 404, f"a room never seen is 404 ({st})")


if __name__ == "__main__":
    run_lab(["mock"], run)
