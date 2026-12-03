#!/usr/bin/env python3
"""Sliding sync connections survive an orderly restart (a deploy).

Before this, every restart answered every client's next request with 400 M_UNKNOWN_POS, and
each app started over from scratch. Now a stopping server saves its connections and the next
process takes them back. On a throwaway server, with `/v4/sync`:

  * after a restart (SIGTERM), the position from before it still works: the next answer holds
    what came since, not the room from scratch, and the server says it took the connection back;
  * whoever was typing went with the old process: the first answer after the restart tells
    the room nobody types, so no app keeps showing someone typing;
  * the saved file is gone once it was read, so after a crash (SIGKILL: nothing saved) the old
    position gets M_UNKNOWN_POS as before, instead of a state that was overtaken meanwhile.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/ssrestarttest.py [--keep]     (--keep leaves the work directory and database)
"""
import os, urllib.parse

from fedlab import check, run_lab

V4 = "/_matrix/client/v4/sync"
FILE = "sliding-sync-connections.json"


def main():
    run_lab(["unused"], run)


def run(hs, peers):
    q = urllib.parse.quote
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "name": "Restarts"}, a)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, b)
    assert st == 200, r

    def say(token, n, word):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m{n}", {"msgtype": "m.text", "body": word}, token)
        assert st == 200, r

    def sync(pos=None):
        body = {
            "conn_id": "main",
            "lists": {"all": {"ranges": [[0, 10]], "timeline_limit": 10, "required_state": []}},
            "extensions": {"typing": {"enabled": True}},
        }
        if pos:
            body["pos"] = pos  # /v4/sync takes it in the body
        return hs.req("POST", f"{V4}?timeout=0", body, a)

    def messages(answer):
        return [e["content"].get("body") for e in answer.get("rooms", {}).get(room, {}).get("timeline", []) if e.get("type") == "m.room.message"]

    def typing(answer):
        return answer.get("extensions", {}).get("typing", {}).get("rooms", {}).get(room)

    say(a, 1, "before")
    st, r = sync()
    assert st == 200, r
    pos = r["pos"]
    hs.typing(b, room, bob, True)
    st, r = sync(pos)
    assert st == 200, r
    pos = r["pos"]
    check(typing(r) == {"user_ids": [bob]}, f"bob types before the restart ({typing(r)})")

    # ---- an orderly restart: the connection is saved and taken back
    hs.stop()
    saved = os.path.join(hs.work, "data", FILE)
    check(os.path.exists(saved), "the stopping server saved its connections")
    if os.path.exists(saved):
        check(oct(os.stat(saved).st_mode & 0o777) == "0o600", f"readable by the server's user only ({oct(os.stat(saved).st_mode & 0o777)})")
    hs.start()
    check(not os.path.exists(saved), "the file is gone once it was read")
    lines = hs.log_lines("took back the sliding sync connections")
    check(len(lines) == 1 and "connections=1" in lines[0], f"the server took the connection back ({lines})")

    say(b, 2, "after")
    st, r = sync(pos)
    check(st == 200, f"the position from before the restart still works ({st} {r.get('errcode', '')})")
    if st == 200:
        got = messages(r)
        initial = r.get("rooms", {}).get(room, {}).get("initial")
        check(got == ["after"] and not initial, f"the answer holds what came since, not the room from scratch ({got}, initial {initial})")
        check(typing(r) == {"user_ids": []}, f"and tells the room nobody types any more ({typing(r)})")
        pos = r["pos"]
        st, r = sync(pos)
        check(st == 200 and typing(r) is None, f"the answer after that says nothing more about typing ({st} {typing(r) if st == 200 else r})")
        pos = r.get("pos", pos)

    # ---- a crash: nothing is saved, and the old file is not there to be taken back
    hs.proc.kill()
    hs.proc.wait()
    hs.proc = None
    check(not os.path.exists(saved), "a killed server saved nothing")
    hs.start()
    st, r = sync(pos)
    check(st == 400 and r.get("errcode") == "M_UNKNOWN_POS", f"after a crash the old position is unknown, as before ({st} {r.get('errcode')})")


if __name__ == "__main__":
    main()
