#!/usr/bin/env python3
"""Paging back in a room ends nobody's call.

Asaroton takes who left a room out of the calls on its SFU. It did so for every membership event
that it stored and that was not a join, also for one that came in as history: an old invitation,
or a leave from before somebody came back, removed them from the call that they were in (#582).
Two servers. Alice and Dave on hs2 are in a room; Dave left it once and came back. Bob on hs1
declined an invitation to it, was invited again and joined. Both get a token for hs1's SFU. Bob
pages back to the start of the room:

  * his history has those old events;
  * neither of the two is removed from the SFU;
  * Dave, who leaves then, is; and so is Bob, kicked.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/callhistorytest.py [--keep]     (--keep leaves the work directories and databases)
"""
import time, urllib.parse

from fedlab import check, run_pair, wait_for
from fedrtctest import PREFIX, sfu_config

q = urllib.parse.quote


def main():
    run_pair(run, hs1_config=sfu_config())


def run(hs1, hs2):
    alice, a = hs2.register("alice")
    dave, d = hs2.register("dave")
    bob, b = hs1.register("bob")
    st, r = hs2.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, a)
    assert st == 200, r
    room = r["room_id"]

    def act(hs, token, what, body=None, path=""):
        st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room)}/{what}{path}", body or {}, token)
        assert st == 200, (what, st, r)

    def talk(count):
        for _ in range(count):
            st, r = hs2.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{time.time_ns()}", {"msgtype": "m.text", "body": "hello"}, a)
            assert st == 200, r

    act(hs2, d, "join")
    act(hs2, d, "leave")
    act(hs2, d, "join")
    act(hs2, a, "invite", {"user_id": bob})
    assert wait_for(lambda: room in hs1.req("GET", "/_matrix/client/v3/sync?timeout=0", None, b)[1].get("rooms", {}).get("invite", {}), 10, 0.2)
    act(hs1, b, "leave")
    talk(5)
    act(hs2, a, "invite", {"user_id": bob})
    talk(5)
    act(hs1, b, "join", path=f"?server_name={q(hs2.name)}")
    # Something new, so that the room's other server is known to have the join.
    assert wait_for(lambda: hs2.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state/m.room.member/{q(bob)}", None, a)[1].get("membership") == "join", 10, 0.2)

    st, r = hs1.req("GET", "/_matrix/client/v1/rtc/transports", None, b)
    url = next(t.get("livekit_url") or t.get("url") for t in r["rtc_transports"] if (t.get("livekit_url") or t.get("url", "")).startswith("ws"))
    for hs, token, member in ((hs1, b, "bobmember"), (hs2, d, "davemember")):
        st, r = hs.req("POST", PREFIX + "/get_token", {"url": url, "server_name": hs1.name, "room_id": room, "slot_id": "m.call#room", "member_id": member}, token)
        check(st == 200, f"{member} gets a token for hs1's SFU ({st})")

    def removed(user):
        return [line for line in hs1.log_lines("removing SFU participant") if f"user_id={user}" in line]

    old, page = [], None
    for _ in range(10):
        st, r = hs1.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=20" + (f"&from={q(page)}" if page else ""), None, b)
        assert st == 200, r
        old += [(e["state_key"], e["content"]["membership"]) for e in r["chunk"] if e["type"] == "m.room.member"]
        page = r.get("end")
        if not page:
            break
    check((dave, "leave") in old and (bob, "leave") in old and old.count((bob, "invite")) == 2, f"Bob's history has the old leaves and invitations ({old})")
    # The removal is a task of its own.
    time.sleep(1)
    check(not removed(bob) and not removed(dave), f"nobody is removed from the SFU ({len(removed(bob))} times Bob, {len(removed(dave))} times Dave)")

    act(hs2, d, "leave")
    check(wait_for(lambda: removed(dave), 10, 0.1), "Dave, who leaves now, is")
    act(hs2, a, "kick", {"user_id": bob})
    check(wait_for(lambda: removed(bob), 10, 0.1), "and Bob, kicked")


if __name__ == "__main__":
    main()
