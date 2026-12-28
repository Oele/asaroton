#!/usr/bin/env python3
"""What another server is told about the room at a state event that was rejected (tracker #699).

Such an event is stored with the state before it. On a throwaway server with mock servers:

  * `/state_ids` and `/state` at it have the last change of the state before it, as they do at a
    message there and at a state event that was accepted;
  * a server sees the event when it was in the room by then, and not when it had left, where the
    history is for those who are in the room.

Needs what scripts/fedlab.py needs. Runs on every storage (ASAROTON_LAB_BACKEND).

Usage: scripts/rejectedstatetest.py [--keep]
"""
from urllib.parse import quote

from fedlab import SQL_TRUE, RoomThere, check, query, run_lab


def run(hs, peers):
    mock, other = peers["mock"], peers["other"]
    _, a = hs.register("alice")
    there, admin, bob, carol = RoomThere.made(mock, hs, a, "admin", "bob", "carol")
    # Bob may not name the room.
    name = lambda user, name: there.write(user, "m.room.name", {"name": name}, state_key="")

    def asked(peer, path):
        status, answer = peer.fed(hs.fed, "GET", f"/_matrix/federation/v1/{path}")
        return answer if status == 200 else {"status": status}

    def state_at(event_id):
        """The IDs that both endpoints give, and what `/state_ids` has for Carol."""
        room = quote(there.room_id, safe="")
        ids = set(asked(mock, f"state_ids/{room}?event_id={quote(event_id)}").get("pdu_ids", ()))
        whole = asked(mock, f"state/{room}?event_id={quote(event_id)}").get("pdus", ())
        return ids, sum(e["type"] == "m.room.member" and e["state_key"] == carol and e["content"]["membership"] == "ban" for e in whole)

    print("-- the state at a rejected event")
    ban = there.member(admin, "ban", carol)
    refused = name(bob, "not his to give")
    # The state there is without the rejected event.
    there.after[refused] = there.before[refused]
    accepted = name(admin, "a name")
    text = there.say(admin, "after all that")
    there.push(ban, refused, accepted, text)
    rejected = query(f"SELECT rejected FROM events WHERE event_id = '{refused}'")
    check(rejected == [[SQL_TRUE]], f"Bob's name for the room is rejected ({rejected})")
    for what, event_id in (("the rejected event", refused), ("the accepted state event after it", accepted), ("a message", text)):
        ids, banned = state_at(event_id)
        expected = set(there.before[event_id].values())
        check(ids == expected, f"/state_ids at {what} has the state before it ({len(expected - ids)} missing, {len(ids - expected)} too many)")
        check(ban in ids and banned == 1, f"/state at {what} has the ban too")

    print("-- who sees it")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{quote(there.room_id)}/state/m.room.history_visibility", {"history_visibility": "joined"}, a)
    assert st == 200, (st, r)
    other.join(hs.fed, there.room_id, "dave")
    there.look()
    seen = name(bob, "seen")
    there.after[seen] = there.before[seen]
    there.push(seen)
    other.leave(hs.fed, there.room_id, "dave")
    there.look()
    unseen = name(bob, "unseen")
    there.after[unseen] = there.before[unseen]
    there.push(unseen)
    # Only who is in the room now is answered at all.
    other.join(hs.fed, there.room_id, "erin")
    shown = lambda event_id: asked(other, f"event/{quote(event_id)}")["pdus"][0]["content"].get("name")
    check(shown(seen) == "seen", f"a server that had just come in sees it ({shown(seen)})")
    check(shown(unseen) is None, f"one that had just left does not ({shown(unseen)})")


if __name__ == "__main__":
    run_lab(["mock", "other"], run)
