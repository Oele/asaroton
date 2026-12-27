#!/usr/bin/env python3
"""What a server outside a room can have this one fetch, with an event that builds on others.

A pushed event can name events that are not here. The server it came from is then asked for them,
and for the room's state at the point where they stop. That server may have come into the room
without us noticing, but it may also have made it all up. On a throwaway server with two mock
homeservers, neither of them in the room as far as is known here:

  * for an event that does not show how its sender came in, or with a join that nobody in the
    room allowed, the server is not asked for the events before it or for the state;
  * an event without prev events is refused and not kept;
  * an event that was set aside for want of an auth event is looked at again, and still the state
    is not asked for;
  * a server whose join got lost is heard and asked for that join, also when it cannot give an
    auth chain, or takes long to;
  * so is the server that let someone else in after its own join got lost;
  * a server that does not answer costs a transaction a limited time, however many events it has;
  * the state events that a server in the room did give are kept when it stops answering.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/outsidergaptest.py
"""
import re, time, urllib.parse

from fedlab import check, query, redacted_v11, run_lab, signed_event, wait_for

RETRY_SECS = 2
NOT_FOUND = (404, {"errcode": "M_NOT_FOUND", "error": "mock"})


def q(text):
    return urllib.parse.quote(text, safe="")


def run(hs, peers):
    outsider, other = peers["outsider"], peers["other"]
    alice, a = hs.register("alice")
    # What `outsider` hands out, and what it was asked for.
    events, missing, asked = {}, [], []
    chain_known, delay, chain_delay = True, 0, 0

    def give(what, answer):
        def serve(handler, m, body=None):
            asked.append(what)
            time.sleep(delay or (chain_delay if what == "chain" else 0))
            handler.answer(*answer(m))
        return serve

    def one(m):
        event = events.get(urllib.parse.unquote(m[1]))
        return (200, {"origin": outsider.name, "origin_server_ts": 1, "pdus": [event]}) if event else NOT_FOUND

    def invited(handler, m, body):
        event = body["event"]
        event["signatures"][outsider.name] = {"ed25519:k1": outsider.sign(redacted_v11(event))}
        handler.answer(200, {"event": event})

    outsider.put_routes[:] = [
        (re.compile(r"/_matrix/federation/v1/get_missing_events/"), give("missing", lambda m: (200, {"events": list(missing)}))),
        (re.compile(r"/_matrix/federation/v2/invite/"), invited),
    ]
    outsider.routes[:] = [
        (re.compile(r"/_matrix/federation/v1/state_ids/"), give("state", lambda m: (200, {"pdu_ids": [], "auth_chain_ids": []}))),
        (re.compile(r"/_matrix/federation/v1/event_auth/"), give("chain", lambda m: (200, {"auth_chain": list(events.values())}) if chain_known else NOT_FOUND)),
        (re.compile(r"/_matrix/federation/v1/event/([^/?]+)"), give("event", one)),
    ]

    def room(**more):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"room_version": "11", "power_level_content_override": {"invite": 0}, **more}, a)
        assert st == 200, (st, r)
        return r["room_id"]

    def state(room_id):
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/state", None, a)
        assert st == 200, (st, r)
        return {(e["type"], e["state_key"]): e["event_id"] for e in r}

    def joined(room_id):
        return hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_id)}/joined_members", None, a)[1]["joined"]

    def event(server, room_id, sender, content, prev, auth, kind="m.room.message", **more):
        return signed_event(server.name, server.key, "ed25519:k1", {
            "type": kind, "room_id": room_id, "sender": sender, "content": content, "prev_events": prev,
            "auth_events": auth, "depth": 100, "origin_server_ts": int(time.time() * 1000), **more})

    def join(server, room_id, sender, prev, auth, **more):
        return event(server, room_id, sender, {"membership": "join", **more}, prev, auth, "m.room.member", state_key=sender)

    def send(server, *pdus):
        began = time.time()
        st, r = server.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}",
                           {"origin": server.name, "origin_server_ts": int(time.time() * 1000), "pdus": list(pdus)})
        assert st == 200, (st, r)
        return r["pdus"], time.time() - began

    def stored(event_id):
        [[rows]] = query(f"SELECT count(*) FROM events WHERE event_id = '{event_id}'")
        return int(rows)

    def nowhere(n):
        return "$" + str(n).rjust(43, "0")

    print("\n== a private room")
    private = room(preset="private_chat")
    there = state(private)
    basis = [there[("m.room.create", "")], there[("m.room.power_levels", "")]]
    nobody = f"@nobody:{outsider.name}"

    gap, ev = event(outsider, private, nobody, {"body": "x"}, [nowhere(1)], [])
    pdus, _ = send(outsider, ev)
    check(pdus[gap].get("error") and not asked, f"for an event without a join its server is asked nothing ({asked}, {str(pdus)[:120]})")

    made_up, ev = join(outsider, private, nobody, [nowhere(2)], [*basis, there[("m.room.join_rules", "")]])
    events[made_up] = ev
    gap, ev = event(outsider, private, nobody, {"body": "x"}, [nowhere(3)], [*basis, made_up])
    pdus, _ = send(outsider, ev)
    check(pdus[gap].get("error") and asked == ["chain"], f"with a join that nobody there allowed, only for that ({asked}, {str(pdus)[:120]})")

    loose, ev = event(outsider, private, nobody, {"body": "x"}, [], [nowhere(4)])
    pdus, _ = send(outsider, ev)
    check(pdus[loose].get("error") and not stored(loose), f"an event without prev events is refused and not kept ({str(pdus)[:120]})")

    events.clear()
    asked.clear()
    lacking, late = join(outsider, private, nobody, [nowhere(5)], [*basis, there[("m.room.join_rules", "")]], displayname="late")
    # Refused for its long type, but kept, and nothing here tells the state at it.
    first, one_ = event(outsider, private, nobody, {"body": "x"}, [nowhere(6)], [*basis, lacking], "x" * 256)
    second, two = event(outsider, private, nobody, {"body": "y"}, [first], [*basis, lacking])
    pdus, _ = send(outsider, one_, two)
    events[lacking] = late
    before = len(asked)
    check(stored(first) and stored(second), f"an event whose join cannot be had is set aside ({str(pdus)[:200]})")
    check(wait_for(lambda: len(asked) >= before + 2, 10 * RETRY_SECS, 0.2), f"and looked at again ({asked})")
    time.sleep(RETRY_SECS)
    check("state" not in asked and "missing" not in asked, f"their server is still not asked for the state ({asked})")
    began = time.time()
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(private)}/send/m.room.message/t1", {"msgtype": "m.text", "body": "hello"}, a)
    check(st == 200 and time.time() - began < 5, f"and the room goes on ({st}, {time.time() - began:.2f} s)")

    print("\n== a join that got lost")
    for how, chain_known, chain_delay in (("with", True, 0), ("without", False, 0), ("with a slow", True, 12)):
        public = room(preset="public_chat")
        ids = state(public)
        events.clear()
        asked.clear()
        carol, in_, ev = outsider.make_join_event(hs.fed, public, "carol")
        events[in_] = ev
        missing[:] = [ev]
        hello, ev = event(outsider, public, carol, {"msgtype": "m.text", "body": "hello"}, [in_],
                          [ids[("m.room.create", "")], ids[("m.room.power_levels", "")], in_])
        pdus, _ = send(outsider, ev)
        check(pdus[hello] == {} and "missing" in asked and carol in joined(public), f"its server is heard, {how} auth chain ({asked}, {str(pdus)[:160]})")
    chain_known, chain_delay = True, 0

    restricted = room(preset="private_chat", initial_state=[{"type": "m.room.join_rules", "state_key": "", "content": {
        "join_rule": "restricted", "allow": [{"type": "m.room_membership", "room_id": public}]}}])
    yan, zoe = f"@yan:{outsider.name}", f"@zoe:{other.name}"
    st, r = hs.req("POST", f"/_matrix/client/v3/rooms/{q(restricted)}/invite", {"user_id": yan}, a)
    assert st == 200, (st, r)
    ids = state(restricted)
    basis = [ids[(kind, "")] for kind in ("m.room.create", "m.room.power_levels", "m.room.join_rules")]
    invite = ids[("m.room.member", yan)]
    in_, ev = join(outsider, restricted, yan, [invite], [*basis, invite])
    events.clear()
    asked.clear()
    events[in_] = ev
    missing[:] = [ev]
    through, ev = join(other, restricted, zoe, [in_], [*basis, in_], join_authorised_via_users_server=yan)
    ev["signatures"][outsider.name] = {"ed25519:k1": outsider.sign(redacted_v11(ev))}
    pdus, _ = send(outsider, ev)
    check(pdus[through] == {} and {yan, zoe} <= set(joined(restricted)), f"so is a server that let someone else in after that ({asked}, {str(pdus)[:200]})")

    print("\n== a server that does not answer")
    events.clear()
    missing.clear()
    asked.clear()
    delay = 20
    many = [event(outsider, private, nobody, {"n": n}, [nowhere(100 + n)], [nowhere(200 + n)]) for n in range(50)]
    pdus, took = send(outsider, *(ev for _, ev in many))
    check(len(pdus) == 50 and all(p.get("error") for p in pdus.values()) and took < 20, f"fifty events of it take {took:.0f} s together, {len(asked)} requests")

    print("\n== a server in the room that stops answering halfway")
    dave = other.join(hs.fed, public, "dave")
    ids = state(public)
    in_ = ids[("m.room.member", dave)]
    auth = [ids[("m.room.create", "")], ids[("m.room.power_levels", "")], in_]
    lost, before = event(other, public, dave, {"body": "lost"}, [nowhere(300)], auth)
    above, ev = event(other, public, dave, {"body": "above"}, [lost], auth)
    given = dict(event(other, public, dave, {"n": n}, [in_], auth) for n in range(25))
    never = [nowhere(400 + n) for n in range(50)]

    def halfway(handler, m):
        event_id = urllib.parse.unquote(m[1])
        if event_id in given or event_id == lost:
            handler.answer(200, {"origin": other.name, "origin_server_ts": 1, "pdus": [given.get(event_id, before)]})
        else:
            time.sleep(0.5)  # until those above have arrived
            handler.close_connection = True

    other.put_routes[:] = [(re.compile(r"/_matrix/federation/v1/get_missing_events/"), lambda handler, m, body: handler.answer(200, {"events": [ev]}))]
    other.routes[:] = [
        (re.compile(r"/_matrix/federation/v1/state_ids/"), lambda handler, m: handler.answer(200, {"pdu_ids": [*given, *never], "auth_chain_ids": []})),
        (re.compile(r"/_matrix/federation/v1/event/([^/?]+)"), halfway),
    ]
    top, pushed = event(other, public, dave, {"body": "top"}, [above], auth)
    pdus, took = send(other, pushed)
    kept = sum(stored(event_id) for event_id in given)
    check(pdus[top].get("error") and kept == len(given), f"{kept} of {len(given)} events it gave are kept ({took:.0f} s, {str(pdus)[:160]})")


if __name__ == "__main__":
    run_lab(["outsider", "other"], run, f"unchecked_event_retry_secs = {RETRY_SECS}")
