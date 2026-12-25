#!/usr/bin/env python3
"""What another server learns of a room through its own membership events.

A server that has sent a join, knock or leave may send it again: the answer to the first time can
have been lost. That second answer has to say no more than the first one did, and nothing at all
once the membership is over. On a throwaway server with a mock homeserver:

  * a join that is sent twice while its user is in the room is accepted twice, and the second
    answer holds the room's state at the join, not what was set after it. Also for a join that
    cites two events, for which no state before it is stored;
  * the same join sent again after its user was banned, or left by itself, is refused;
  * a knock is accepted twice while it stands, also when it was answered with an invitation in
    the meantime, and refused once it was turned down;
  * a template for a leave is given only for a user who is in the room, invited or knocking;
  * after the last user here left the room, someone they invited can still decline, and nobody can
    join or knock through this server.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/joinreplaytest.py
"""
import re, urllib.parse

from fedlab import check, redacted_v11, run_lab, signed_event

VERSION = "11"


def q(text):
    return urllib.parse.quote(text, safe="")


def take_invite(far):
    """A route of `far` that signs every invitation it gets."""

    def serve(handler, m, body):
        event = body["event"]
        event["signatures"].setdefault(far.name, {})["ed25519:k1"] = far.sign(redacted_v11(event))
        handler.answer(200, {"event": event})

    return serve


def run(hs, peers):
    far = peers["far"]
    far.put_routes.append((re.compile(r"/_matrix/federation/v2/invite/"), take_invite(far)))
    _, a = hs.register("alice")

    def room(**more):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom",
                       {"preset": "public_chat", "room_version": VERSION, "topic": "old topic", **more}, a)
        assert st == 200, (st, r)
        return r["room_id"]

    def put(room_id, path, body):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room_id)}/{path}", body, a)
        assert st == 200, (st, r)
        return r["event_id"]

    def moderate(room_id, action, user):
        st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/{action}", {"user_id": user}, a)
        assert st == 200, (st, r)

    def send(kind, room_id, event_id, ev):
        version = "v2" if kind != "knock" else "v1"
        return far.fed(hs.fed, "PUT", f"/_matrix/federation/{version}/send_{kind}/{q(room_id)}/{q(event_id)}", ev)

    def template(kind, room_id, user):
        ver = "" if kind == "leave" else f"?ver={VERSION}"
        return far.fed(hs.fed, "GET", f"/_matrix/federation/v1/make_{kind}/{q(room_id)}/{q(user)}{ver}")

    def resign(ev):
        bare = {k: v for k, v in ev.items() if k not in ("unsigned", "signatures", "hashes", "event_id", "origin")}
        return signed_event(far.name, far.key, "ed25519:k1", bare)

    def topics(answer):
        return [e["content"].get("topic") for e in answer.get("state", []) if e["type"] == "m.room.topic"]

    def joined(localpart, two_prev):
        """Join with an event that is kept, to be sent again. Returns (room, user, event ID, event)."""
        room_id = room()
        older = put(room_id, "send/m.room.message/1", {"msgtype": "m.text", "body": "one"})
        put(room_id, "send/m.room.message/2", {"msgtype": "m.text", "body": "two"})
        user, event_id, ev = far.make_join_event(hs.fed, room_id, localpart, VERSION)
        if two_prev:
            ev["prev_events"] = [*ev["prev_events"], older]
            event_id, ev = resign(ev)
        st, r = send("join", room_id, event_id, ev)
        check(st == 200 and topics(r) == ["old topic"], f"the join is accepted, with the state before it ({st}, {topics(r)})")
        return room_id, user, event_id, ev

    for two_prev in (False, True):
        kind = "two prev events" if two_prev else "one prev event"
        print(f"\n== a join with {kind}")
        room_id, user, event_id, ev = joined(f"bob{int(two_prev)}", two_prev)
        put(room_id, "state/m.room.topic/", {"topic": "new topic"})
        st, r = send("join", room_id, event_id, ev)
        check(st == 200 and topics(r) == ["old topic"], f"sent again while in the room, it gets the same state ({st}, {topics(r)})")
        members = [e for e in r.get("state", []) if e["type"] == "m.room.member" and e["state_key"] == user]
        check(not members, f"without the join itself ({len(members)})")
        moderate(room_id, "ban", user)
        put(room_id, "state/m.room.topic/", {"topic": "after the ban"})
        st, r = send("join", room_id, event_id, ev)
        check(st == 403 and "state" not in r, f"sent again after a ban, it is refused ({st} {str(r)[:120]})")

        room_id, user, event_id, ev = joined(f"carol{int(two_prev)}", two_prev)
        far.leave(hs.fed, room_id, f"carol{int(two_prev)}")
        st, r = send("join", room_id, event_id, ev)
        check(st == 403 and "state" not in r, f"sent again after its user left, it is refused ({st} {str(r)[:120]})")

    print("\n== a knock")
    room_id = room(preset="private_chat", initial_state=[{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}])
    user = f"@dora:{far.name}"
    st, r = template("knock", room_id, user)
    assert st == 200, (st, r)
    event_id, ev = resign(r["event"] | {"origin_server_ts": 1_700_000_000_000})
    st, r = send("knock", room_id, event_id, ev)
    check(st == 200 and r.get("knock_room_state"), f"a knock is accepted ({st})")
    st, r = send("knock", room_id, event_id, ev)
    check(st == 200, f"and accepted when it is sent again ({st} {str(r)[:120]})")
    moderate(room_id, "invite", user)
    st, r = send("knock", room_id, event_id, ev)
    check(st == 200, f"also after an invitation in answer to it ({st} {str(r)[:120]})")
    moderate(room_id, "kick", user)
    st, r = send("knock", room_id, event_id, ev)
    check(st == 403 and "knock_room_state" not in r, f"but not once it was turned down ({st} {str(r)[:120]})")

    print("\n== a template for a leave")
    room_id, user, _, _ = joined("erin", False)
    st, r = template("leave", room_id, user)
    check(st == 200, f"for a member there is one ({st})")
    st, r = template("leave", room_id, f"@nobody:{far.name}")
    check(st == 403 and "event" not in r, f"for a user who was never there, there is none ({st} {str(r)[:120]})")
    moderate(room_id, "ban", user)
    st, r = template("leave", room_id, user)
    check(st == 403 and "event" not in r, f"nor for one who was banned ({st} {str(r)[:120]})")
    private = room(preset="private_chat")
    st, r = template("leave", private, f"@fred:{far.name}")
    check(st == 403 and "event" not in r, f"nor in a private room its server is not in ({st} {str(r)[:120]})")

    print("\n== a room that everybody here has left")
    room_id = room()
    gina, hugo = f"@gina:{far.name}", f"@hugo:{far.name}"
    moderate(room_id, "invite", gina)
    _, join_id, join = far.make_join_event(hs.fed, room_id, "hugo", VERSION)
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(room_id)}/leave", {}, a)
    assert st == 200, (st, r)
    st, r = send("join", room_id, join_id, join)
    check(st == 403 and "state" not in r, f"a join that was prepared before is refused ({st} {str(r)[:120]})")
    st, r = template("join", room_id, hugo)
    check(st in (403, 404), f"and there is no new template for one ({st} {str(r)[:120]})")
    st, r = template("leave", room_id, gina)
    check(st == 200, f"whom they invited gets a template to decline with ({st} {str(r)[:120]})")
    if st == 200:
        leave_id, leave = resign(r["event"] | {"origin_server_ts": 1_700_000_000_000})
        st, r = send("leave", room_id, leave_id, leave)
        check(st == 200, f"and the answer is taken ({st} {str(r)[:120]})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], run)
