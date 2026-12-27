#!/usr/bin/env python3
"""What a sync asks the database about device lists does not grow with the number of users.

Alice leaves a room with members of another server, or their devices changed while she was away.
Classic sync, sliding sync and `/keys/changes` name who is in `changed` and who in `left`, and ask
as often for who is in which room for a hundred users as for three. Who still shares another room
with her is not in `left`, and comes in `changed`.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/devicelistqueriestest.py [--keep]
"""
import os, urllib.parse

os.environ["RUST_LOG"] = "info,sqlx::query=debug"

from fedlab import check, run_lab, wait_for

API = "/_matrix/client/v3"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
FEW, MANY = 3, 110
q = lambda s: urllib.parse.quote(s, safe="")


def run(hs, peers):
    peer = peers["peer"]
    asked = {}

    def queries(ask):
        # Those about who is in which room. Meanwhile the server fetches device lists.
        before = len(hs.log_lines("room_memberships"))
        answer = ask()
        return len(hs.log_lines("room_memberships")) - before, answer

    def ok(token, method, path, body=None):
        st, r = hs.req(method, path, body, token)
        assert st == 200, (path, st, r)
        return r

    for size in (FEW, MANY):
        _, a = hs.register(f"alice{size}")
        rooms = [ok(a, "POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"] for _ in range(2)]
        users = [f"@u{size}x{n}:{peer.name}" for n in range(size)]
        for user in users:
            peer.join(hs.fed, rooms[0], user[1:].split(":")[0])
        # One of them is in the other room too.
        peer.join(hs.fed, rooms[1], users[0][1:].split(":")[0])
        wait_for(lambda: len(ok(a, "GET", f"{API}/rooms/{q(rooms[0])}/joined_members")["joined"]) == size + 1, 10)

        def sync(since):
            return ok(a, "GET", f"{API}/sync?timeout=0&since={q(since)}")

        def slide(pos=None):
            return ok(a, "POST", SLIDING + ("" if pos is None else f"?pos={q(pos)}&timeout=0"), {"conn_id": "c", "extensions": {"e2ee": {"enabled": True}}})

        since = ok(a, "GET", f"{API}/sync?timeout=0")["next_batch"]
        pos = slide()["pos"]
        pos = slide(pos)["pos"]
        since = sync(since)["next_batch"]

        def three(what, expected):
            nonlocal since, pos
            n, r = queries(lambda: sync(since))
            to = r["next_batch"]
            lists = r.get("device_lists", {})
            here = {k: set(lists.get(k, [])) for k in ("changed", "left")}
            check(here == expected, f"{what}, {size} users: /sync names them ({[len(v) for v in here.values()]})")
            asked["/sync", what, size] = n
            n, r = queries(lambda: ok(a, "GET", f"{API}/keys/changes?from={q(since)}&to={q(to)}"))
            here = {k: set(r.get(k, [])) for k in ("changed", "left")}
            check(here == expected, f"{what}, {size} users: /keys/changes names them ({[len(v) for v in here.values()]})")
            asked["/keys/changes", what, size] = n
            n, r = queries(lambda: slide(pos))
            lists = r["extensions"].get("e2ee", {}).get("device_lists", {})
            here = {k: set(lists.get(k, [])) for k in ("changed", "left")}
            check(here == expected, f"{what}, {size} users: sliding sync names them ({[len(v) for v in here.values()]})")
            asked["sliding sync", what, size] = n
            since, pos = to, r["pos"]

        edus = [{"edu_type": "m.device_list_update", "content": {
            "user_id": user, "device_id": "D", "stream_id": 5, "prev_id": [], "deleted": True}} for user in users]
        for n in range(0, size, 50):
            st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/t{size}x{n}",
                             {"origin": peer.name, "origin_server_ts": 1, "pdus": [], "edus": edus[n:n + 50]})
            assert st == 200, r
        three("changed devices", {"changed": set(users), "left": set()})
        ok(a, "POST", f"{API}/rooms/{q(rooms[0])}/leave", {})
        three("a room that was left", {"changed": set(), "left": set(users[1:])})

    for (where, what, size), many in asked.items():
        if size == MANY:
            few = asked[where, what, FEW]
            check(many <= few + 2, f"{what}: {where} makes no more queries for {MANY} users than for {FEW} ({few}, {many})")


if __name__ == "__main__":
    run_lab(["peer"], run)
