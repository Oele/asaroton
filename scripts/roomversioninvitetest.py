#!/usr/bin/env python3
"""An invitation does not decide which version a room has.

The first thing a server hears of a room is often an invitation, and that names the room's version.
Any server can send one, for any room and with any version. Asaroton kept the version of the first
invitation for good: when a user joined the real room later, its events were read by the wrong rules,
the user could say nothing there (403) and saw nothing. The lab: two homeservers and a mock server
that sends the invitations.

  * after such an invitation (version 1 or 10 for a room of version 11, 11 for one of version 1), a
    join gives the room its real version, and messages go both ways;
  * another user with such an invitation can still sync, and is told that it is over: the room knows
    nothing of it (tracker #468);
  * of two invitations that disagree the last one counts, and both users can see and decline theirs;
  * the room's own invitation after it is shown, can be taken back, and can be accepted;
  * the same for a room that a user knocks on;
  * for a room this server is in, an invitation with another version is refused, and so is one whose
    room ID is not of that version.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/roomversioninvitetest.py [--keep]     (--keep leaves the work directories and databases)
"""
import time
import urllib.parse

from fedlab import Peer, check, run_pair, signed_event, signed_event_v1, wait_for

API, FED = "/_matrix/client/v3", "/_matrix/federation"
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
q = lambda s: urllib.parse.quote(s, safe="")


def scenario(here, there, mock):
    mock.destination = here.name
    bob, b = there.register("bob")

    def ok(hs, method, path, body, token):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    def rooms(token):
        st, r = here.req("GET", API + "/sync?timeout=0", None, token)
        return r.get("rooms", {}) if st == 200 else {"error": (st, r)}

    def wrong_invite(room, user, version):
        event = {"type": "m.room.member", "room_id": room, "sender": f"@evil:{mock.name}", "state_key": user, "content": {"membership": "invite"},
                 "auth_events": [], "prev_events": [], "depth": 5, "origin_server_ts": int(time.time() * 1000)}
        if version in ("1", "2"):
            event["prev_events"] = event["auth_events"] = [[f"$some:{mock.name}", {"sha256": "aGFzaA"}]]
            event = signed_event_v1(mock.name, mock.key, "ed25519:k1", event)
            event_id = event["event_id"]
        else:
            event["prev_events"] = event["auth_events"] = ["$" + "a" * 43]
            event_id, event = signed_event(mock.name, mock.key, "ed25519:k1", event)
        return mock.fed(here.fed, "PUT", f"{FED}/v2/invite/{q(room)}/{q(event_id)}", {"room_version": version, "event": event, "invite_room_state": []})

    def talk(room, user, token):
        """Whether what each says in the room reaches the other."""
        seen = []
        for hs, t, other, other_t, text in ((here, token, there, b, f"from {user}"), (there, b, here, token, f"to {user}")):
            st, r = hs.req("PUT", f"{API}/rooms/{q(room)}/send/m.room.message/{time.time_ns()}", {"msgtype": "m.text", "body": text}, t)
            arrived = lambda: text in [e["content"].get("body") for e in other.req("GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=20", None, other_t)[1].get("chunk", [])]
            seen.append(st == 200 and wait_for(arrived, 10))
        return seen

    def slide(token, pos=None):
        st, r = here.req("POST", f"{SLIDING}?timeout=0" + (f"&pos={q(pos)}" if pos else ""), {"conn_id": "one", "lists": {"all": {
            "ranges": [[0, 20]], "timeline_limit": 1, "required_state": [["m.room.member", "$ME"]]}}}, token)
        assert st == 200, (st, r)
        return r

    version_here = lambda room: here.query(f"SELECT room_version FROM rooms WHERE room_id = '{room}'")
    join = lambda room, token: here.req("POST", f"{API}/join/{q(room)}?via={q(there.name)}&server_name={q(there.name)}", {}, token)

    for n, (real, told) in enumerate((("11", "1"), ("11", "10"), ("1", "11"))):
        print(f"-- a room of version {real}, an invitation that says {told}")
        ann, a = here.register(f"ann{n}")
        cas, c = here.register(f"cas{n}")
        room = ok(there, "POST", "/createRoom", {"preset": "public_chat", "room_version": real, "name": "Real"}, b)["room_id"]
        for user in (ann, cas):
            st, r = wrong_invite(room, user, told)
            check(st == 200, f"{user} gets it ({st}, {r.get('error', '')})")
        before, position = ok(here, "GET", "/sync?timeout=0", None, c)["next_batch"], slide(c)
        check(room in position["rooms"], f"{cas} has it in both kinds of sync")
        st, r = join(room, a)
        check(st == 200, f"{ann} joins the room ({st}, {r.get('error', '')})")
        check(version_here(room) == [[real]], f"which has its own version here ({version_here(room)})")
        seen = talk(room, ann, a)
        check(seen == [True, True], f"what they say gets through, both ways ({seen})")
        found = rooms(c)
        check("error" not in found and room not in found.get("invite", {}), f"{cas}'s sync works, without the invitation: the room has none for them ({found.get('error') or list(found)})")
        told_so = ok(here, "GET", f"/sync?timeout=0&since={q(before)}", None, c)["rooms"]
        check(room in told_so.get("leave", {}), f"and an app that was showing it hears that it is over ({ {k: list(v) for k, v in told_so.items()} })")
        own = [e["content"].get("membership") for e in slide(c, position["pos"])["rooms"].get(room, {}).get("required_state", [])]
        check(own == ["leave"], f"with sliding sync too ({own})")
        st, r = wrong_invite(room, cas, told)
        check(st == 400 and room not in rooms(c).get("invite", {}), f"the same invitation again is refused: the version is certain now ({st}, {r})")

    print("-- two invitations that disagree, and nobody joins")
    for n, (first, second) in enumerate((("1", "11"), ("11", "1"), ("2", "10"))):
        fay, f = here.register(f"fay{n}")
        gus, g = here.register(f"gus{n}")
        room = f"!nobody{n}:{mock.name}"
        sent = [wrong_invite(room, user, version)[0] for user, version in ((fay, first), (gus, second))]
        check(sent == [200, 200] and version_here(room) == [[second]], f"version {first} and then {second}: the last one counts ({sent}, {version_here(room)})")
        shown = [room in rooms(token).get("invite", {}) for token in (f, g)]
        check(shown == [True, True], f"both users see theirs ({shown})")
        done = [here.req("POST", f"{API}/rooms/{q(room)}/leave", {}, token)[0] for token in (f, g)]
        left = [found.get("error") or room not in found.get("invite", {}) for found in (rooms(f), rooms(g))]
        check(done == [200, 200] and left == [True, True], f"and can decline it ({done}, {left})")

    print("-- the room's own invitation comes after it")
    dan, d = here.register("dan")
    room = ok(there, "POST", "/createRoom", {"preset": "private_chat", "room_version": "11", "name": "Private"}, b)["room_id"]
    wrong_invite(room, dan, "1")
    ok(there, "POST", f"/rooms/{q(room)}/invite", {"user_id": dan}, b)
    names = lambda: [e["content"].get("name") for e in rooms(d).get("invite", {}).get(room, {}).get("invite_state", {}).get("events", []) if e["type"] == "m.room.name"]
    check(names() == ["Private"], f"it is shown ({names()})")
    ok(there, "POST", f"/rooms/{q(room)}/kick", {"user_id": dan}, b)
    check(wait_for(lambda: room not in rooms(d).get("invite", {}), 10), "and gone when it is taken back")
    ok(there, "POST", f"/rooms/{q(room)}/invite", {"user_id": dan}, b)
    st, r = join(room, d)
    seen = talk(room, dan, d)
    check(st == 200 and seen == [True, True], f"a second one is accepted ({st}, {seen})")

    print("-- a knock")
    eve, e = here.register("eve")
    room = ok(there, "POST", "/createRoom", {"preset": "private_chat", "room_version": "11", "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, b)["room_id"]
    wrong_invite(room, eve, "1")
    ok(here, "POST", f"/rooms/{q(room)}/leave", {}, e)
    st, r = here.req("POST", f"{API}/knock/{q(room)}?via={q(there.name)}&server_name={q(there.name)}", {}, e)
    check(st == 200 and room in rooms(e).get("knock", {}) and version_here(room) == [["11"]], f"tells the version as well ({st}, {r}, {version_here(room)})")
    ok(there, "POST", f"/rooms/{q(room)}/invite", {"user_id": eve}, b)
    st, r = join(room, e)
    check(st == 200 and talk(room, eve, e) == [True, True], f"and she can come in ({st})")

    print("-- room IDs of another form")
    for room, version in ((f"!abc:{there.name}", "12"), ("!" + "b" * 43, "11")):
        st, r = wrong_invite(room, eve, version)
        check((st, r.get("errcode")) == (400, "M_INVALID_PARAM"), f"{room[:20]} with version {version} ({st}, {r})")


if __name__ == "__main__":
    mock = Peer("mock")
    run_pair(lambda here, there: scenario(here, there, mock), hs1_peers=[mock])
