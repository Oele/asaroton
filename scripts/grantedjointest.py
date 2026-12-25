#!/usr/bin/env python3
"""A join that only another server can grant does not undo what this server knows of the room.

In a room with join rule `restricted`, someone who may invite has to vouch for each join. When
nobody here can, the join goes through another server, also when this server has members in the
room. That server answers with the room's state as it knows it, and this can be older than ours:
an event of ours may still be on its way.

On two throwaway servers, with a room of the other one:

  * Ann is in the room, by a join that the other server granted;
  * Dave accepts an invitation, and Ann sets her name; the other server fails to store both, so
    that they stay on their way. A topic that Alice sets there does not get here in the same way;
  * Carl joins, which only the other server can grant: Dave is still in the room, can send, and
    his app hears nothing of a leave; Ann's new name stays, and the topic comes along;
  * once the other server stores events again, both agree on the members, and messages go both ways;
  * in another room Bea has removed Alice, which the other server does not know yet. It grants Dora's
    join in Alice's name. That does not hold here, so Dora gets an error, and the other server hears
    that she is not in the room after all.

Needs what scripts/fedlab.py needs. Takes about 20 seconds.

Usage: scripts/grantedjointest.py
"""
import urllib.parse

from fedlab import BACKEND, check, create_trigger, drop_trigger, failure, run_pair, wait_for

API = "/_matrix/client/v3"
q = lambda s: urllib.parse.quote(s, safe="")


def block(hs, when):
    """`hs` fails to store the events that match `when`."""
    if BACKEND != "postgres":
        create_trigger("lab_block", "BEFORE INSERT", "events", when.format(row="NEW."), failure("lab: not now"), hs)
        return
    hs.query(f"""
        CREATE FUNCTION lab_block() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF {when.format(row="NEW.")} THEN RAISE EXCEPTION 'lab: not now'; END IF;
            RETURN NEW;
        END $$;
        CREATE TRIGGER lab_block BEFORE INSERT ON events FOR EACH ROW EXECUTE FUNCTION lab_block();""")


def unblock(hs):
    drop_trigger("lab_block", "events", hs)
    if BACKEND == "postgres":
        hs.query("DROP FUNCTION lab_block()")


def scenario(here, there):
    def ok(hs, method, path, body=None, token=None):
        st, r = hs.req(method, API + path, body, token)
        assert st == 200, (method, path, st, r)
        return r

    (alice, a), (ann, n), (carl, c), (dave, d) = there.register("alice"), here.register("ann"), here.register("carl"), here.register("dave")
    allowed = ok(there, "POST", "/createRoom", {"preset": "public_chat", "room_version": "11"}, a)["room_id"]
    room = ok(there, "POST", "/createRoom", {
        "preset": "private_chat", "room_version": "11", "power_level_content_override": {"invite": 50},
        "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {
            "join_rule": "restricted", "allow": [{"type": "m.room_membership", "room_id": allowed}]}}]}, a)["room_id"]
    join = lambda where, token: here.req("POST", f"{API}/join/{q(where)}?via={q(there.name)}&server_name={q(there.name)}", {}, token)
    members = lambda hs, token: ok(hs, "GET", f"/rooms/{q(room)}/joined_members", None, token)["joined"]
    say = lambda hs, token, text: hs.req("PUT", f"{API}/rooms/{q(room)}/send/m.room.message/{text}", {"msgtype": "m.text", "body": text}, token)

    for token in (n, c):
        assert join(allowed, token)[0] == 200
    st, r = join(room, n)
    check(st == 200 and ann in members(here, n), f"Ann joins, vouched for by the other server ({st}, {r.get('error', '')})")

    ok(there, "POST", f"/rooms/{q(room)}/invite", {"user_id": dave}, a)
    assert wait_for(lambda: room in ok(here, "GET", "/sync?timeout=0", None, d)["rooms"].get("invite", {}), 10)
    block(there, f"{{row}}event_type = 'm.room.member' AND {{row}}state_key IN ('{ann}', '{dave}')")
    st, r = join(room, d)
    assert st == 200, (st, r)
    ok(here, "PUT", f"/profile/{q(ann)}/displayname", {"displayname": "Ann of here"}, n)
    assert wait_for(lambda: members(here, n)[ann].get("display_name") == "Ann of here", 10)
    before = ok(here, "GET", "/sync?timeout=0", None, d)["next_batch"]
    check(dave in members(here, n) and dave not in members(there, a), "Dave accepts his invitation, which the other server does not know yet")

    block(here, "{row}event_type = 'm.room.topic'")
    ok(there, "PUT", f"/rooms/{q(room)}/state/m.room.topic", {"topic": "New"}, a)
    topic = lambda: here.req("GET", f"{API}/rooms/{q(room)}/state/m.room.topic", None, n)
    # Not the lines in which the other server says it of ours.
    assert wait_for(lambda: any("failed to process PDU" in line for line in here.log_lines("lab: not now")), 20)
    unblock(here)
    check(topic()[0] == 404, "and a topic that Alice sets does not get here")

    st, r = join(room, c)
    check(st == 200, f"Carl joins, vouched for by the other server ({st}, {r.get('error', '')})")
    found = members(here, n)
    check(set(found) == {alice, ann, carl, dave}, f"all four are in the room here ({sorted(found)})")
    check(found.get(ann, {}).get("display_name") == "Ann of here", f"and Ann's new name is still there ({found.get(ann)})")
    check(topic() == (200, {"topic": "New"}), f"the topic has come along with the join ({topic()})")
    rooms = ok(here, "GET", f"/sync?timeout=0&since={q(before)}", None, d)["rooms"]
    check(room not in rooms.get("leave", {}), f"Dave's app hears nothing of a leave ({ {k: list(v) for k, v in rooms.items()} })")
    st, r = say(here, d, "dave-is-here")
    check(st == 200, f"Dave can send to the room ({st}, {r.get('error', '')})")
    found = members(here, n)
    check(set(found) == {alice, ann, carl, dave}, f"and all four are still in it ({sorted(found)})")

    # Not while the other server is halfway with Dave's message.
    assert wait_for(lambda: any(r["event_id"] in line for line in here.log_lines("remote rejected PDU")), 20)
    unblock(there)
    st, r = say(here, c, "carl-is-here")
    check(st == 200, f"Carl can send too ({st}, {r.get('error', '')})")
    bodies = lambda hs, token: {e["content"].get("body") for e in ok(hs, "GET", f"/rooms/{q(room)}/messages?dir=b&limit=50", None, token)["chunk"]}
    check(wait_for(lambda: {"dave-is-here", "carl-is-here"} <= bodies(there, a), 60, 0.5), f"what they say arrives at the other server ({bodies(there, a)})")
    check(wait_for(lambda: set(members(there, a)) == {alice, ann, carl, dave}, 20, 0.5), f"which has all four as well ({sorted(members(there, a))})")
    check(say(there, a, "alice-is-here")[0] == 200 and wait_for(lambda: "alice-is-here" in bodies(here, d), 20, 0.5), "and what Alice says arrives here")

    (bea, e), (dora, o) = here.register("bea"), here.register("dora")
    room = ok(there, "POST", "/createRoom", {
        "preset": "private_chat", "room_version": "11", "power_level_content_override": {"invite": 50, "events": {}, "users": {alice: 60, bea: 100}},
        "initial_state": [{"type": "m.room.join_rules", "state_key": "", "content": {
            "join_rule": "restricted", "allow": [{"type": "m.room_membership", "room_id": allowed}]}}]}, a)["room_id"]
    assert [join(allowed, token)[0] for token in (e, o)] == [200, 200]
    assert wait_for(lambda: {bea, dora} <= set(ok(there, "GET", f"/rooms/{q(allowed)}/joined_members", None, a)["joined"]), 20)
    st, r = join(room, e)
    assert st == 200, (st, r)
    block(there, f"({{row}}event_type = 'm.room.power_levels' OR {{row}}event_type = 'm.room.member' AND {{row}}state_key = '{alice}')")
    ok(here, "POST", f"/rooms/{q(room)}/kick", {"user_id": alice}, e)
    # Nobody here can vouch for a join any more.
    ok(here, "PUT", f"/rooms/{q(room)}/state/m.room.power_levels", {"invite": 50, "users": {alice: 60}}, e)
    check(set(members(there, a)) == {alice, bea} and set(members(here, e)) == {bea}, "Bea removes Alice from another room, which the other server does not know yet")
    st, r = join(room, o)
    check(st == 403 and set(members(here, e)) == {bea}, f"it grants Dora's join in the name of Alice, which does not hold here ({st}, {r})")
    check(any("does not hold here" in line for line in here.log_lines("another server granted")), "for that reason")
    check(set(members(there, a)) == {alice, bea}, f"and she is no member at the other server either ({sorted(members(there, a))})")
    unblock(there)


if __name__ == "__main__":
    run_pair(scenario)
