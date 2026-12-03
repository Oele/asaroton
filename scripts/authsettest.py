#!/usr/bin/env python3
"""An event's auth events are exactly the right set, for outliers too.

The auth rules reject an event whose auth events hold two entries for one type and state key,
or entries of types the event does not need. asaroton left out an auth event named twice while
parsing, so that rule never saw it; and events fetched as outliers (an auth event another event
cites) and the events of a join were checked only against the state their auth events make,
not by the rules on the auth events themselves. Events that other servers reject were accepted
(tracker #148, after Synapse's GHSA-jhjh). On a throwaway server, with mallory of a mock server
in alice's public room:

  * a message of mallory's that names its member event twice among its auth events does not
    reach alice (it is rejected: the transaction's answer says nothing of it, as for every
    event that fails the auth rules);
  * nor does a message that cites a name change of mallory's (fetched from the mock as an
    outlier) whose auth events hold an event of a type a member event does not need: that name
    change is rejected, and so is what rests on it;
  * a message with the right auth events reaches alice.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/authsettest.py [--keep]     (--keep leaves the work directory and database)
"""
import re, time, urllib.parse

from fedlab import check, run_lab, signed_event

q = urllib.parse.quote


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
    assert st == 200, r
    room = r["room_id"]
    mallory = remote.join(hs.fed, room, "mallory")
    st, state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/state", None, a)
    assert st == 200, state
    by_key = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    create, power = by_key[("m.room.create", "")], by_key[("m.room.power_levels", "")]
    rules, visibility = by_key[("m.room.join_rules", "")], by_key[("m.room.history_visibility", "")]
    member = by_key[("m.room.member", mallory)]
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=1", None, a)
    latest = r["chunk"][0]["event_id"]

    def event(ev_type, content, auth, prev, depth, state_key=None):
        ev = {"type": ev_type, "room_id": room, "sender": mallory, "content": content, "auth_events": auth,
              "prev_events": [prev], "depth": depth, "origin_server_ts": int(time.time() * 1000)}
        if state_key is not None:
            ev["state_key"] = state_key
        return signed_event(remote.name, remote.key, "ed25519:k1", ev)

    def deliver(event_id, ev):
        txn = {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []}
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", txn)
        assert st == 200, (st, r)
        return r.get("pdus", {}).get(event_id, {})

    def text(body, auth):
        return event("m.room.message", {"msgtype": "m.text", "body": body}, auth, latest, 50)

    x_id, x = text("X: names its member event twice", [create, power, member, member])
    deliver(x_id, x)

    # A name change with one auth event too many, served by the mock when asked for.
    w_id, w = event("m.room.member", {"membership": "join", "displayname": "Mallory, renamed"},
                    [create, power, rules, member, visibility], latest, 50, mallory)

    def serve_event(handler, m):
        if urllib.parse.unquote(m.group(1)) == w_id:
            return handler.answer(200, {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [w]})
        handler.answer(404, {"errcode": "M_NOT_FOUND", "error": "mock: no such event"})

    remote.routes.append((re.compile(r"/_matrix/federation/v1/event/([^/?]+)"), serve_event))
    y_id, y = text("Y: cites the name change with an auth event too many", [create, power, w_id])
    deliver(y_id, y)

    ok_id, ok = text("OK: the right auth events", [create, power, member])
    deliver(ok_id, ok)
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=20", None, a)
    bodies = [e.get("content", {}).get("body", "") for e in r.get("chunk", []) if e.get("type") == "m.room.message"]
    check(not any(b.startswith("X:") for b in bodies), f"a message naming mallory's member event twice among its auth events does not reach alice ({bodies})")
    check(not any(b.startswith("Y:") for b in bodies), "nor one citing a name change with an auth event of a type it does not need")
    names = [e.get("content", {}).get("displayname") for e in r.get("chunk", []) if e.get("type") == "m.room.member"]
    check("Mallory, renamed" not in names, f"and that name change is not in the room either ({names})")
    check(any(b.startswith("OK:") for b in bodies), "a message with the right auth events reaches alice")


if __name__ == "__main__":
    main()
