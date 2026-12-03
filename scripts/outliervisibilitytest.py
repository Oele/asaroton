#!/usr/bin/env python3
"""An event whose state is not known goes to another server redacted, not whole.

A server in a room may fetch any of its events with `/event`, and gets each as its users may
see it under the room's history visibility: redacted where they may not. That rule needs the
state at the event. An outlier (an event fetched on its own, or as an auth event) has none, and
went out whole whatever the visibility said (tracker #137). On a throwaway server, in a room
whose history is visible to members from their join on (`joined`), with a mock server whose
user joins after two messages, one of which is then made an outlier in the database:

  * a message from before the join comes redacted, as before;
  * so does the outlier from before the join (it came whole);
  * a message from after the join comes whole, and so do the create event and the mock
    server's own membership.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/outliervisibilitytest.py [--keep]     (--keep leaves the work directory and database)
"""
import urllib.parse, uuid

from fedlab import check, query, run_lab

q = urllib.parse.quote


def main():
    run_lab(["late"], run)


def run(hs, peers):
    late = peers["late"]
    alice, a = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {
        "preset": "public_chat", "room_version": "11",
        "initial_state": [{"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "joined"}}],
    }, a)
    assert st == 200, r
    room = r["room_id"]

    def say(body):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body}, a)
        assert st == 200, r
        return r["event_id"]

    before = say("before the join")
    outlier = say("before the join, an outlier")
    # As an event fetched on its own is kept: no state at it. (A fresh process, so that no copy
    # of the event from before is kept in memory.)
    query(f"UPDATE events SET outlier = TRUE, state_group = NULL WHERE event_id = '{outlier}'")
    hs.stop()
    hs.start()
    eve = late.join(hs.fed, room, "eve")
    after = say("after the join")

    def fetched(event_id):
        st, r = late.fed(hs.fed, "GET", f"/_matrix/federation/v1/event/{q(event_id, safe='')}")
        assert st == 200, (st, r)
        return r["pdus"][0]

    check("body" not in fetched(before)["content"], "a message from before the join comes redacted")
    got = fetched(outlier)
    check("body" not in got["content"], f"so does the outlier from before the join ({got['content']})")
    check(fetched(after)["content"].get("body") == "after the join", "a message from after the join comes whole")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=f&limit=1", None, a)
    create_id = r["chunk"][0]["event_id"]
    create = fetched(create_id)
    check(create["type"] == "m.room.create" and create["content"].get("room_version") == "11", "the create event comes whole")
    rows = query(f"SELECT event_id FROM events WHERE room_id = '{room}' AND event_type = 'm.room.member' AND state_key = '{eve}'")
    check(bool(rows) and fetched(rows[0][0])["content"].get("membership") == "join", "and so does the mock server's own membership")


if __name__ == "__main__":
    main()
