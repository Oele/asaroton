#!/usr/bin/env python3
"""Partial-state joins ("faster joins", Matrix v1.6) on the resident side, the way a joining
Synapse uses them (it asks for them by default since 1.76).

A server that joins with `omit_members=true` gets the state before its join without the
memberships, and fetches those afterwards with `/state_ids`. On a throwaway server, with mock
servers that join its rooms:

  * a join without the flag gets every membership, and an `auth_chain` that is complete by
    itself: every auth event of the join, of the state and of the chain, also those that are in
    `state` too, and nothing that no event cites;
  * a partial join of a named room gets no memberships, says so (`members_omitted`), names the
    servers with joined members before the join (`servers_in_room`), and sends nothing twice:
    no event of `state` is repeated in `auth_chain`;
  * what it gets is enough to check the join and every state event: each of their auth events
    is in `state` or `auth_chain`, also the joiner's own earlier leave, which `state` leaves out;
  * the joining server gets the exact state before its join from both `/state_ids` and
    `/state`, including its user's earlier leave. Both give the same auth chain;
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


def check_ids(label, actual, expected):
    """Event order can vary. Every expected event must occur exactly once."""
    seen = set(actual)
    duplicates = len(actual) - len(seen)
    check(seen == expected and not duplicates,
          f"{label} ({len(expected - seen)} missing, {len(seen - expected)} extra, {duplicates} repeated)")


def auth_ids(events):
    return {ref for e in events for ref in e["auth_events"]}


def send_join(peer, hs, room_id, localpart, query="", version="v2"):
    """Send a signed join and return its ID, the signed event and the response body."""
    _, event_id, ev = peer.make_join_event(hs.fed, room_id, localpart)
    st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/{version}/send_join/{q(room_id, safe='')}/{q(event_id, safe='')}{query}", ev)
    assert st == 200, (st, r)
    if version == "v1":
        assert r[0] == 200, r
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
    _, join_event, full = send_join(joiner, hs, named, "fred")
    members = sorted(key(e) for e in full["state"] if e["type"] == "m.room.member")
    check(members == sorted(f"m.room.member|{u}" for u in (alice, bob, dave)) and not full.get("members_omitted"), f"a join without omit_members gets every membership ({members})")
    initial = {event_id(e) for e in full["state"]}
    check(len({key(e) for e in full["state"]}) == len(full["state"]), "the full state has one event per type and state key")
    check_ids("its auth chain has every event that is cited, whether in the state or not, and no other",
              [event_id(e) for e in full["auth_chain"]], auth_ids(full["state"] + full["auth_chain"] + [join_event]))
    fred_left = joiner.leave(hs.fed, named, "fred")

    # ---- carol was in the room and left; she comes back with a partial join
    joiner.join(hs.fed, named, "carol")
    carol_left = joiner.leave(hs.fed, named, "carol")
    join_id, join_event, r = send_join(joiner, hs, named, "carol", "?omit_members=true")
    state_keys = sorted(key(e) for e in r["state"])
    check(r.get("members_omitted") is True, f"the answer says members were left out ({r.get('members_omitted')})")
    check(not any(e["type"] == "m.room.member" for e in r["state"]), f"a named room's partial state has no memberships ({state_keys})")
    check({"m.room.create|", "m.room.power_levels|", "m.room.join_rules|", "m.room.name|"} <= set(state_keys), f"and the rest of the state ({state_keys})")
    servers = r.get("servers_in_room")
    check(servers == sorted([hs.name, other.name]), f"servers_in_room: those with joined members before the join, not the joiner's, whose user had left ({servers})")
    partial = [event_id(e) for e in r["state"]]
    check_ids("the partial join keeps every state event other than memberships", partial,
              {event_id(e) for e in full["state"] if e["type"] != "m.room.member"})
    chain = [event_id(e) for e in r["auth_chain"]]
    required = auth_ids(r["state"] + r["auth_chain"] + [join_event]) - set(partial)
    check_ids("the auth chain covers the join and partial state without repeating state", chain, required)
    check(carol_left in chain, "Carol's earlier leave, an auth event of her join, is in auth_chain")

    # ---- the resync, as the joining server does it next
    st, ids = joiner.fed(hs.fed, "GET", f"/_matrix/federation/v1/state_ids/{q(named, safe='')}?event_id={q(join_id, safe='')}")
    st2, whole = joiner.fed(hs.fed, "GET", f"/_matrix/federation/v1/state/{q(named, safe='')}?event_id={q(join_id, safe='')}")
    assert st == 200 and st2 == 200, (st, st2)
    # Both endpoints could agree on the wrong side of Carol's join. Only Fred's and
    # Carol's memberships have changed since the full response, and both had left.
    before_carol = initial | {fred_left, carol_left}
    check_ids("/state_ids gives the state before Carol returns", ids["pdu_ids"], before_carol)
    check_ids("/state gives the state before Carol returns", [event_id(e) for e in whole["pdus"]], before_carol)
    # Check references too, in case both endpoints omit the same auth event.
    required = auth_ids(whole["pdus"] + whole["auth_chain"])
    check_ids("/state gives the whole auth chain, with what is in the state too", [event_id(e) for e in whole["auth_chain"]], required)
    check_ids("/state_ids gives the whole auth chain, with what is in the state too", ids["auth_chain_ids"], required)

    # ---- a room without a name keeps the memberships of its heroes
    unnamed = room()
    _, _, r = send_join(joiner, hs, unnamed, "erin", "?omit_members=true")
    members = sorted(key(e) for e in r["state"] if e["type"] == "m.room.member")
    check(r.get("members_omitted") is True and members == sorted(f"m.room.member|{u}" for u in (alice, bob, dave)), f"a room without a name keeps its heroes' memberships ({members})")

    # ---- v1 ignores the flag
    _, join_event, r = send_join(joiner, hs, named, "gina", "?omit_members=true", version="v1")
    check(not r.get("members_omitted"), "send_join v1 ignores omit_members")
    check_ids("v1 gives the full state before Gina joins, with Carol back in the room",
              [event_id(e) for e in r["state"]], initial | {fred_left, join_id})
    check_ids("and an auth chain with every event that is cited",
              [event_id(e) for e in r["auth_chain"]], auth_ids(r["state"] + r["auth_chain"] + [join_event]))


if __name__ == "__main__":
    main()
