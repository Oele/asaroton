#!/usr/bin/env python3
"""A new invite after one declined and forgotten at once reaches sliding sync (tracker #124).

K has a sliding sync connection and sees an invite from B. K then sends /leave and /forget
straight after each other, as matrix-sdk does when an invite is declined, so the connection
never hears of the leave (forgotten rooms are not shown). B invites K again: the next answer
on the same connection must carry the room with its new invite. Before #124 the room only
counted in the list and was missing from the answer, because the invite's stripped state was
the same as the first one's. Both the unstable endpoint and /v4/sync; a variant where the
leave did reach the connection first, as a control.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/reinvitetest.py
"""
import urllib.parse, uuid

from fedlab import check, run_lab

q = lambda s: urllib.parse.quote(s, safe="")
UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"


def run(hs, peers):
    for dialect in ("unstable", "v4"):
        for synced_leave in (False, True):
            label = f"{dialect}{', leave synced first' if synced_leave else ''}"
            print(f"-- {label}")
            k, kt = hs.register(f"k{uuid.uuid4().hex[:6]}")
            b, bt = hs.register(f"b{uuid.uuid4().hex[:6]}")
            # A list like matrix-sdk's room list: the room name and own membership as state.
            if dialect == "v4":
                path, lst = V4, {"range": [0, 9], "timeline_limit": 1, "required_state": {"include": [
                    {"type": "m.room.name", "state_key": ""}, {"type": "m.room.member", "state_key": "$ME"}]}}
            else:
                path, lst = UNSTABLE, {"ranges": [[0, 9]], "timeline_limit": 1,
                                       "required_state": [["m.room.name", ""], ["m.room.member", "$ME"]]}
            body = {"conn_id": "rl", "lists": {"all": lst}}

            def sync(pos):
                # /v4/sync takes `pos` and `timeout` in the body; the unstable endpoint in the query.
                if dialect == "v4":
                    req = dict(body, timeout=0, **({"pos": pos} if pos else {}))
                    st, r = hs.req("POST", path, req, kt)
                else:
                    st, r = hs.req("POST", f"{path}?timeout=0" + (f"&pos={q(pos)}" if pos else ""), body, kt)
                assert st == 200, (st, r)
                return r

            r = sync(None)
            pos = r["pos"]
            st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "invite": [k]}, bt)
            room = r["room_id"]
            r = sync(pos)
            pos = r["pos"]
            key = "stripped_state" if dialect == "v4" else "invite_state"
            check(room in r.get("rooms", {}) and r["rooms"][room].get(key), f"{label}: K sees the first invite")
            st, _ = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/leave", {}, kt)
            if synced_leave:
                pos = sync(pos)["pos"]
            st2, _ = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/forget", {}, kt)
            check(st == 200 and st2 == 200, f"{label}: K declines and forgets ({st}, {st2})")
            pos = sync(pos)["pos"]
            st, _ = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/invite", {"user_id": k}, bt)
            check(st == 200, f"{label}: B invites K again ({st})")
            r = sync(pos)
            got = r.get("rooms", {}).get(room, {})
            check(bool(got.get(key)), f"{label}: the new invite is in the answer ({sorted(got)})")


if __name__ == "__main__":
    run_lab(["mock"], run)
