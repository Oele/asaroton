#!/usr/bin/env python3
"""Partial-state joins ("faster joins", Matrix v1.6) on the resident side, the way a joining
Synapse uses them (it asks for them by default since 1.76).

A server that joins with `omit_members=true` gets the state before its join without the
memberships, and fetches those afterwards with `/state_ids`. On a throwaway server, with mock
servers that join its rooms:

  * a join without the flag gets every membership, as before;
  * a partial join of a named room gets no memberships, says so (`members_omitted`), names the
    servers with joined members before the join (`servers_in_room`), and sends nothing twice:
    no event of `state` is repeated in `auth_chain`;
  * what it gets is enough to check the join and every state event: each of their auth events
    is in `state` or `auth_chain`, also the joiner's own earlier leave, which `state` leaves out;
  * the joining server then gets the whole state before its join from `/state_ids` and `/state`,
    memberships included: the resync completes the room;
  * in a room without a name, the memberships of its heroes stay (so it can be named at once);
  * `send_join` v1 has nowhere to say members were left out, so it ignores the flag.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/partialjointest.py [--keep]     (--keep leaves the work directory and database)
"""
import hashlib, urllib.parse

from fedlab import b64, canonical, check, run_lab

q = urllib.parse.quote

# What the redaction algorithm of room version 11 keeps of an event's content.
KEPT_CONTENT = {
    "m.room.member": ("membership", "join_authorised_via_users_server", "third_party_invite"),
    "m.room.join_rules": ("join_rule", "allow"),
    "m.room.power_levels": ("ban", "events", "events_default", "invite", "kick", "redact", "state_default", "users", "users_default"),
    "m.room.history_visibility": ("history_visibility",),
    "m.room.redaction": ("redacts",),
}
KEPT_TOP = ("type", "room_id", "sender", "state_key", "content", "hashes", "depth", "prev_events", "auth_events", "origin_server_ts")


def main():
    run_lab(["joiner", "other"], run)


def event_id(ev):
    """An event's ID in room version 11 (the events carry none): the hash of its redacted form."""
    redacted = {k: v for k, v in ev.items() if k in KEPT_TOP}
    if ev["type"] != "m.room.create":
        kept = KEPT_CONTENT.get(ev["type"], ())
        redacted["content"] = {k: v for k, v in ev["content"].items() if k in kept}
        third = redacted["content"].get("third_party_invite")
        if isinstance(third, dict):
            redacted["content"]["third_party_invite"] = {k: v for k, v in third.items() if k == "signed"}
    return "$" + b64(hashlib.sha256(canonical(redacted)).digest(), urlsafe=True)


def key(ev):
    return f"{ev['type']}|{ev.get('state_key', '')}"


def send_join(peer, hs, room_id, localpart, query="", version="v2"):
    """A signed join as `localpart` of `peer`; returns (event_id, response body)."""
    _, event_id, ev = peer.make_join_event(hs.fed, room_id, localpart)
    st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/{version}/send_join/{q(room_id, safe='')}/{q(event_id, safe='')}{query}", ev)
    assert st == 200, (st, r)
    if version == "v1":
        r = r[1]
    return event_id, ev, r


def run(hs, peers):
    joiner, other = peers["joiner"], peers["other"]
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")

    def room(name=None):
        body = {"preset": "public_chat", "room_version": "11"}
        if name:
            body["name"] = name
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", body, a)
        assert st == 200, r
        room_id = r["room_id"]
        st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room_id)}", {}, b)
        assert st == 200, r
        other.join(hs.fed, room_id, "dave")
        return room_id

    named = room("Lobby")
    dave = f"@dave:{other.name}"

    # ---- without the flag: everything, as before
    _, _, full = send_join(joiner, hs, named, "fred")
    members = sorted(key(e) for e in full["state"] if e["type"] == "m.room.member")
    check(members == sorted(f"m.room.member|{u}" for u in (alice, bob, dave)) and not full.get("members_omitted"), f"a join without omit_members gets every membership ({members})")
    joiner.leave(hs.fed, named, "fred")

    # ---- carol was in the room and left; she comes back with a partial join
    joiner.join(hs.fed, named, "carol")
    left = joiner.leave(hs.fed, named, "carol")
    join_id, join_event, r = send_join(joiner, hs, named, "carol", "?omit_members=true")
    state_keys = sorted(key(e) for e in r["state"])
    check(r.get("members_omitted") is True, f"the answer says members were left out ({r.get('members_omitted')})")
    check(not any(e["type"] == "m.room.member" for e in r["state"]), f"a named room's partial state has no memberships ({state_keys})")
    check({"m.room.create|", "m.room.power_levels|", "m.room.join_rules|", "m.room.name|"} <= set(state_keys), f"and the rest of the state ({state_keys})")
    servers = r.get("servers_in_room")
    check(servers == sorted([hs.name, other.name]), f"servers_in_room: those with joined members before the join, not the joiner's, whose user had left ({servers})")
    in_state = {event_id(e) for e in r["state"]}
    in_chain = {event_id(e) for e in r["auth_chain"]}
    check(not (in_state & in_chain), f"no event of state is repeated in auth_chain ({len(in_state & in_chain)})")
    known = in_state | in_chain
    missing = [a for e in r["state"] + r["auth_chain"] + [join_event] for a in e["auth_events"] if a not in known]
    check(not missing, f"every auth event of the join and of what came is in state or auth_chain ({len(missing)} missing)")
    check(left in in_chain, "carol's earlier leave, an auth event of her join, is in auth_chain")

    # ---- the resync, as the joining server does it next
    st, ids = joiner.fed(hs.fed, "GET", f"/_matrix/federation/v1/state_ids/{q(named, safe='')}?event_id={q(join_id, safe='')}")
    st2, whole = joiner.fed(hs.fed, "GET", f"/_matrix/federation/v1/state/{q(named, safe='')}?event_id={q(join_id, safe='')}")
    keys = sorted(key(e) for e in whole.get("pdus", []))
    expected_members = sorted(f"m.room.member|{u}" for u in (alice, bob, dave, f"@carol:{joiner.name}", f"@fred:{joiner.name}"))
    check(st == 200 and st2 == 200 and sorted(k for k in keys if k.startswith("m.room.member")) == expected_members, f"/state at the join then gives every membership before it ({st}, {st2}, {keys})")
    check(set(ids.get("pdu_ids", [])) == {event_id(e) for e in whole.get("pdus", [])} and in_state <= set(ids.get("pdu_ids", [])), "and /state_ids the same events, the partial state among them")

    # ---- a room without a name keeps the memberships of its heroes
    unnamed = room()
    _, _, r = send_join(joiner, hs, unnamed, "erin", "?omit_members=true")
    members = sorted(key(e) for e in r["state"] if e["type"] == "m.room.member")
    check(r.get("members_omitted") is True and members == sorted(f"m.room.member|{u}" for u in (alice, bob, dave)), f"a room without a name keeps its heroes' memberships ({members})")

    # ---- v1 ignores the flag
    _, _, r = send_join(joiner, hs, named, "gina", "?omit_members=true", version="v1")
    check(not r.get("members_omitted") and any(e["type"] == "m.room.member" for e in r["state"]), "send_join v1 ignores omit_members and sends every membership")


if __name__ == "__main__":
    main()
