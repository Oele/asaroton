#!/usr/bin/env python3
"""The state where branches of a room meet, for one event after another that names the same ones.

It is worked out once, and again when something changed that it rests on. On a throwaway server
with a mock server whose users write on branches, `/state_ids` at the event that names them says
which state this server has there:

  * somebody without power invites, and at the same time an admin says that this takes power. Where
    the two meet, there is no invitation, also not for the second event that names both. In room
    version 10 redacted power levels do not say it any more, so after their redaction the third
    event has the invitation: redacted by a user of this server, and by one of the other;
  * an administrator deletes the room, and it is joined again. On SQLite its next branches get the
    numbers of state groups that the ones before had. Where they meet, the state is that of these.

A server that is built for tests works out each such state again as well, and the script fails when
the two differ.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/branchesmeettest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, time, urllib.parse

import fedlab
from fedlab import BACKEND, RoomThere, check, query, run_lab, wait_for
from roomadminfedtest import admin, ok

LEVELS = "m.room.power_levels"


def q(text):
    return urllib.parse.quote(text, safe="")


def group(event_id):
    """The state group of an event."""
    return int(query(f"SELECT state_group FROM events WHERE event_id = '{event_id}'")[0][0])


def groups(room=None):
    """How many state groups a room has, or the highest number of all."""
    what = f"count(*) FROM state_groups WHERE room_id = '{room}'" if room else "max(id) FROM state_groups"
    return int(query(f"SELECT {what}")[0][0] or 0)


def run(hs, peers):
    far = peers["far"]
    _, a = hs.register("alice")
    _, operator = admin(hs)
    user = lambda name: f"@{name}:{far.name}"
    chain = set()

    def sends(there, event_id):
        found = there.push(event_id)
        assert found == {}, found
        return event_id

    def asks(path):
        st, r = far.fed(hs.fed, "GET", f"/_matrix/federation/v1/{path}")
        assert st == 200, (path, st, r)
        return r

    def before(there, event_id):
        """The state before an event as this server has it."""
        r = asks(f"state_ids/{q(there.room_id)}?event_id={q(event_id)}")
        chain.update(r["auth_chain_ids"])
        return set(r["pdu_ids"])

    def join(there, name, prevs):
        return sends(there, there.member(user(name), "join", None, prevs))

    # What version 10 keeps of power levels when it redacts them: not who may invite.
    fedlab.KEPT_CONTENT[LEVELS] = fedlab.KEPT_CONTENT_V1[LEVELS]
    for by in ("here", "there"):
        there, bob, carl = RoomThere.made(far, hs, a, "bob", "carl", room_version="10")
        fork = there.last
        invitation = sends(there, there.member(carl, "invite", user("new"), [fork]))
        users = there.known[there.state[LEVELS, ""]]["content"]["users"]
        levels = sends(there, there.write(bob, LEVELS, {"users": users, "invite": 50}, [fork], state_key=""))
        branches = [invitation, levels]
        first, second = (before(there, join(there, name, branches)) for name in ("dora", "ed"))
        check(levels in first and invitation not in first, f"redacted {by}: before that there is no invitation where the branches meet")
        check(second == first, f"redacted {by}: nor for the second event that names them")
        if by == "here":
            st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(there.room_id)}/redact/{q(levels)}/one", {}, a)
            assert st == 200, (st, r)
        else:
            sends(there, there.write(bob, "m.room.redaction", {}, redacts=levels))
        third = before(there, join(there, "finn", branches))
        check(third == first | {invitation}, f"redacted {by}: and afterwards there is ({len(third - first)} more, {len(first - third)} fewer)")

    there, bob, _ = RoomThere.made(far, hs, a, "bob", "carl", room_version="10")
    room, fork = there.room_id, there.last
    branches = [join(there, name, [fork]) for name in ("dora", "ed")]
    numbers = [group(event_id) for event_id in branches]
    met = join(there, "finn", branches)
    chain.clear()
    check(set(branches) <= before(there, met), "both are there where their branches meet")
    for event_id in chain - there.events.keys() - there.known.keys():
        there.known[event_id] = asks(f"event/{q(event_id)}")["pdus"][0]
    ok(hs, "DELETE", f"/_synapse/admin/v1/rooms/{q(room)}", {}, operator)
    check(wait_for(lambda: groups(room) == 0, 20), "the room is deleted")

    alice = hs.req("GET", "/_matrix/client/v3/account/whoami", None, a)[1]["user_id"]
    events = lambda ids: [there.events.get(i) or there.known[i] for i in ids]
    state = there.after[met]
    template = {"type": "m.room.member", "room_id": room, "sender": alice, "state_key": alice, "content": {"membership": "join"}, "prev_events": [met],
                "auth_events": [state[k] for k in (("m.room.create", ""), (LEVELS, ""), ("m.room.join_rules", ""), ("m.room.member", alice))],
                "depth": there.depth + 1, "origin_server_ts": int(time.time() * 1000)}
    far.routes.insert(0, (re.compile(r"/_matrix/federation/v1/make_join/"), lambda h, m: h.answer(200, {"room_version": "10", "event": template})))
    far.put_routes.insert(0, (re.compile(r"/_matrix/federation/v2/send_join/"), lambda h, m, body: h.answer(200, {
        "origin": far.name, "event": body, "members_omitted": False, "state": events(state.values()), "auth_chain": events(there.auth_chain(state.values()))})))
    ok(hs, "POST", f"/_matrix/client/v3/join/{q(room)}?via={q(far.name)}&server_name={q(far.name)}", {}, a)
    there.depth += 1
    there.look()
    # The new room began with fewer groups: some more, up to where the branches were.
    while groups() < numbers[0] - 1:
        sends(there, there.write(bob, "m.room.topic", {"topic": f"number {groups()}"}, state_key=""))
    fork = there.last
    branches = [join(there, name, [fork]) for name in ("gus", "hal")]
    if BACKEND == "sqlite":
        check([group(event_id) for event_id in branches] == numbers, f"new branches have the numbers of the ones before ({numbers})")
    now = before(there, join(there, "ivy", branches))
    check(now == set(there.before[there.last].values()), "where they meet is the state of these")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    run_lab(["far"], run)
