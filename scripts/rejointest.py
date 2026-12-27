#!/usr/bin/env python3
"""Joining a room that lives on other servers: which server is asked, and what the join says.

Two servers, and a mock server that is not in the rooms:

  * a room that everybody here has left, and that goes on elsewhere, can be joined again and
    knocked on by its ID or by an alias of this server, without a server to join through. That
    holds for a room that was made here and for one whose ID names no server. When the client
    names servers, only those are asked;
  * a server that does not know the room, or cannot tell whether the user may join, is not the
    last word: the next one is asked. When all refuse, the client hears why it may not join
    rather than that some server does not know;
  * what the client adds to its join is in the event, as in a room that is here already. Its
    name and picture are those of the profile, and what only a server sets is left out. More
    than an event can hold is refused before another server is asked.

Needs what scripts/fedlab.py needs. Takes about twenty seconds.

Usage: scripts/rejointest.py [--keep]     (--keep leaves the work directories and databases)
"""
import re, time, urllib.parse, uuid

from fedlab import Peer, check, run_pair, wait_for

API = "/_matrix/client/v3"


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs1, hs2, stranger):
    alice, a = hs1.register("alice")
    bob, b = hs2.register("bob")
    st, r = hs1.req("PUT", f"{API}/profile/{q(alice)}/displayname", {"displayname": "Alice"}, a)
    assert st == 200, r
    # What the mock server answers to make_join, or, with `late`, only to send_join.
    refusal = [404, {"errcode": "M_NOT_FOUND", "error": "mock: no such room"}]
    late = False
    asked = []

    def make_join(handler, m):
        asked.append(m[1])
        if not late:
            return handler.answer(*refusal)
        event = {"type": "m.room.member", "room_id": urllib.parse.unquote(m[1]), "sender": alice, "state_key": alice, "content": {"membership": "join"},
                 "depth": 9, "prev_events": [], "auth_events": [], "origin_server_ts": int(time.time() * 1000)}
        handler.answer(200, {"room_version": "11", "event": event})

    def send_join(handler, m, body):
        asked.append("send_join")
        handler.answer(*refusal)

    stranger.routes.append((re.compile(r"/_matrix/federation/v1/make_join/([^/]+)/"), make_join))
    stranger.put_routes.append((re.compile(r"/_matrix/federation/v2/send_join/"), send_join))

    def create(hs, token, **extra):
        st, r = hs.req("POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11", **extra}, token)
        assert st == 200, r
        return r["room_id"]

    def enter(what, room, body=None, via=()):
        """`join` or `knock` as alice."""
        query = "&".join(f"via={q(server)}&server_name={q(server)}" for server in via)
        return hs1.req("POST", f"{API}/{what}/{q(room)}?{query}", body or {}, a)

    def member(room):
        """Alice's membership event as the other server has it."""
        st, r = hs2.req("GET", f"{API}/rooms/{q(room)}/state/m.room.member/{q(alice)}", None, b)
        return r if st == 200 else {}

    def moved_out(**extra):
        """A room made by alice that only bob is still in."""
        room = create(hs1, a, **extra)
        st, r = hs2.req("POST", f"{API}/join/{q(room)}?via={q(hs1.name)}&server_name={q(hs1.name)}", {}, b)
        assert st == 200, r
        st, r = hs1.req("POST", f"{API}/rooms/{q(room)}/leave", {}, a)
        assert st == 200, r
        assert wait_for(lambda: member(room).get("membership") == "leave", 10, 0.2)
        return room

    # ------------------------------------------------------------------------------------
    print("-- back into a room that everybody here has left")
    for version in ("11", "12"):
        room = moved_out(room_version=version)
        st, r = enter("join", room)
        check(st == 200 and member(room).get("membership") == "join", f"version {version}: by its ID ({st}, {r.get('error', '')})")
    name = f"hall{uuid.uuid4().hex[:6]}"
    room = moved_out(room_alias_name=name)
    st, r = enter("join", f"#{name}:{hs1.name}")
    check(st == 200 and r.get("room_id") == room and member(room).get("membership") == "join", f"by an alias of this server ({st}, {r.get('error', '')})")
    room = moved_out()
    asked.clear()
    st, r = enter("join", room, via=[stranger.name])
    check(st in (403, 404) and asked and member(room).get("membership") == "leave", f"a client that names a server is not taken through another ({st}, {r.get('error', '')})")
    room = moved_out(initial_state=[{"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "public"}}], power_level_content_override={"users": {alice: 100, bob: 100}})
    st, r = hs2.req("PUT", f"{API}/rooms/{q(room)}/state/m.room.join_rules/", {"join_rule": "knock"}, b)
    assert st == 200, r
    st, r = enter("knock", room, {"reason": "let me in"})
    check(st == 200 and member(room).get("membership") == "knock", f"and a knock gets there ({st}, {r.get('error', '')})")
    alone = create(hs1, a)
    assert hs1.req("POST", f"{API}/rooms/{q(alone)}/leave", {}, a)[0] == 200
    st, r = enter("join", alone)
    check(st in (403, 404), f"a room that nobody is in any more stays closed ({st}, {r.get('errcode')})")

    # ------------------------------------------------------------------------------------
    print("-- which answer counts")
    for status, errcode in ((404, "M_NOT_FOUND"), (400, "M_UNABLE_TO_AUTHORISE_JOIN"), (400, "M_UNABLE_TO_GRANT_JOIN")):
        refusal[:] = [status, {"errcode": errcode, "error": "mock: not here"}]
        room = create(hs2, b)
        asked.clear()
        st, r = enter("join", room, via=[stranger.name, hs2.name])
        check(st == 200 and len(asked) == 1 and member(room).get("membership") == "join", f"after {errcode} the next server is asked ({st}, {r.get('error', '')})")
        closed = create(hs2, b, preset="private_chat")
        st, r = enter("join", closed, via=[hs2.name, stranger.name])
        check(st == 403 and r.get("errcode") == "M_FORBIDDEN" and "mock" not in r.get("error", ""), f"and that alice is not invited is told rather than {errcode} ({st}, {r})")

    late = True
    room = create(hs2, b)
    asked.clear()
    st, r = enter("join", room, via=[stranger.name, hs2.name])
    check(st == 200 and asked[1:] == ["send_join"] and member(room).get("membership") == "join", f"also when it is the answer to send_join ({st}, {r.get('error', '')}, {asked[1:]})")
    late = False

    # ------------------------------------------------------------------------------------
    print("-- what the client adds to its join")
    room = create(hs2, b)
    added = {"org.example.greeting": {"text": "hello"}, "reason": "curious", "membership": "ban", "displayname": "Not Alice", "join_authorised_via_users_server": alice}
    st, r = enter("join", room, added, via=[hs2.name])
    check(st == 200 and member(room) == {"membership": "join", "displayname": "Alice", "org.example.greeting": {"text": "hello"}, "reason": "curious"},
          f"is in the event, but not what the server sets ({st}, {member(room)})")
    asked.clear()
    room = create(hs2, b)
    st, r = enter("join", room, {"org.example.greeting": "x" * 61_000}, via=[stranger.name, hs2.name])
    check(st == 413 and r.get("errcode") == "M_TOO_LARGE" and not asked, f"more than fits is refused, and no server is asked ({st}, {r.get('errcode')}, asked {len(asked)} times)")


if __name__ == "__main__":
    stranger = Peer("stranger")
    run_pair(lambda hs1, hs2: run(hs1, hs2, stranger), hs1_peers=[stranger])
