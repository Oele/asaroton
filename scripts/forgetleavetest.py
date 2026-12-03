#!/usr/bin/env python3
"""A declined invite reaches every sliding sync connection that showed it (tracker #125).

K is invited and has two devices, each with a sliding sync connection that has shown the
invite. On device A, K declines and forgets at once (/leave then /forget, as matrix-sdk does).
Device B's connection never asked about the room again, and forgotten rooms are not shown:
it must still be told of the leave once, or it shows the declined invite for good (Synapse
sends the leave once). The same for a joined room left and forgotten on another device.
Both the unstable endpoint and /v4/sync.

    ASAROTON_BIN=target/debug/asaroton python3 scripts/forgetleavetest.py
"""
import json, urllib.parse, urllib.request, uuid

from fedlab import check, run_lab

q = lambda s: urllib.parse.quote(s, safe="")
UNSTABLE = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
V4 = "/_matrix/client/v4/sync"


def run(hs, peers):
    def login(user, password):
        st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password",
                       "identifier": {"type": "m.id.user", "user": user}, "password": password})
        assert st == 200, r
        return r["access_token"]

    for dialect in ("unstable", "v4"):
        for joined in (False, True):
            label = f"{dialect}, {'joined room' if joined else 'invite'}"
            print(f"-- {label}")
            name = f"k{uuid.uuid4().hex[:6]}"
            st, r = hs.req("POST", "/_matrix/client/v3/register", {"username": name, "password": "pw-" + name,
                           "auth": {"type": "m.login.dummy"}})
            assert st == 200, r
            k, a = r["user_id"], r["access_token"]
            b_dev = login(name, "pw-" + name)
            inviter, it = hs.register(f"i{uuid.uuid4().hex[:6]}")
            if dialect == "v4":
                lst = {"range": [0, 9], "timeline_limit": 1, "required_state": {"include": [{"type": "m.room.member", "state_key": "$ME"}]}}
            else:
                lst = {"ranges": [[0, 9]], "timeline_limit": 1, "required_state": [["m.room.member", "$ME"]]}
            body = {"conn_id": "rl", "lists": {"all": lst}}

            def sync(token, pos):
                if dialect == "v4":
                    st, r = hs.req("POST", V4, dict(body, timeout=0, **({"pos": pos} if pos else {})), token)
                else:
                    st, r = hs.req("POST", f"{UNSTABLE}?timeout=0" + (f"&pos={q(pos)}" if pos else ""), body, token)
                assert st == 200, (st, r)
                return r

            pos_b = sync(b_dev, None)["pos"]
            st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "invite": [k]}, it)
            room = r["room_id"]
            if joined:
                hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, a)
            r = sync(b_dev, pos_b)
            pos_b = r["pos"]
            check(room in r.get("rooms", {}), f"{label}: device B's connection shows the room")
            st1, _ = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/leave", {}, a)
            st2, _ = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/forget", {}, a)
            check(st1 == 200 and st2 == 200, f"{label}: on device A, K leaves and forgets ({st1}, {st2})")
            r = sync(b_dev, pos_b)
            got = r.get("rooms", {}).get(room)
            told = got is not None and (
                got.get("membership") == "leave"
                or any(e.get("type") == "m.room.member" and e.get("state_key") == k
                       and e.get("content", {}).get("membership") == "leave"
                       for e in got.get("timeline", []) + got.get("required_state", [])))
            check(told, f"{label}: device B is told of the leave ({sorted(got) if got else 'room not in the answer'})")
            r = sync(b_dev, r["pos"])
            check(room not in r.get("rooms", {}), f"{label}: and then the forgotten room is gone")


if __name__ == "__main__":
    run_lab(["mock"], run)
