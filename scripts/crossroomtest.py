#!/usr/bin/env python3
"""An event cannot pull in another room's events by naming them.

An event names earlier events (prev_events) and the events that authorise it (auth_events);
they must be in its own room. Asaroton looked them up by ID alone: an event in room A naming
an event of room B got room B's state as the state before it, and its links were stored
whatever room they led into. A server in room A that knew one event ID of a private room B
could then read B's state, history and auth chain through room A (tracker #142, after
Synapse's GHSA-qcjr and GHSA-27p5). On a throwaway server, with alice in a private room B and
a public room A, and a mock server whose user is in A only:

  * an event of the mock's in A whose prev_events name alice's message in B is refused;
  * one whose auth_events name it, too;
  * neither A's state at those events, nor A's history from them, nor their auth chain, as the
    mock server asks for them, holds anything of room B;
  * an ordinary event of the mock's in A is still taken;
  * and links into room B stored before the fix (planted here in the database: that event's
    state set to B's, edges and auth links to B's message) lead nowhere.

Needs what scripts/fedlab.py needs. Takes about ten seconds.

Usage: scripts/crossroomtest.py [--keep]     (--keep leaves the work directory and database)
"""
import time, urllib.parse

from fedlab import BACKEND, base, check, event_key, query, run_lab, signed_event

q = urllib.parse.quote


def main():
    run_lab(["remote"], run)


def run(hs, peers):
    remote = peers["remote"]
    alice, a = hs.register("alice")

    def create(preset, name):
        st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": preset, "room_version": "11", "name": name, "initial_state": [
            {"type": "m.room.history_visibility", "state_key": "", "content": {"history_visibility": "shared"}}]}, a)
        assert st == 200, r
        return r["room_id"]

    room_b = create("private_chat", "Private B")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room_b)}/send/m.room.message/b1", {"msgtype": "m.text", "body": "secret of room B"}, a)
    assert st == 200, r
    secret = r["event_id"]
    st, b_state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_b)}/state", None, a)
    assert st == 200, b_state
    b_ids = {e["event_id"] for e in b_state} | {secret}

    room_a = create("public_chat", "Public A")
    mallory = remote.join(hs.fed, room_a, "mallory")
    st, a_state = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_a)}/state", None, a)
    assert st == 200, a_state
    by_key = {(e["type"], e["state_key"]): e["event_id"] for e in a_state}
    auth = [by_key[("m.room.create", "")], by_key[("m.room.power_levels", "")], by_key[("m.room.member", mallory)]]
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_a)}/messages?dir=b&limit=1", None, a)
    latest = r["chunk"][0]["event_id"]

    def send(prev, auth_events, body):
        event_id, ev = signed_event(remote.name, remote.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": room_a, "sender": mallory, "content": {"msgtype": "m.text", "body": body},
            "prev_events": prev, "auth_events": auth_events, "depth": 100, "origin_server_ts": int(time.time() * 1000)})
        txn = {"origin": remote.name, "origin_server_ts": int(time.time() * 1000), "pdus": [ev], "edus": []}
        st, r = remote.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{time.time_ns()}", txn)
        assert st == 200, (st, r)
        return event_id, r.get("pdus", {}).get(event_id, {})

    def leaks(event_id):
        """What of room B the mock gets when it asks about `event_id` through room A."""
        found = {}
        st, r = remote.fed(hs.fed, "GET", f"/_matrix/federation/v1/state_ids/{q(room_a, safe='')}?event_id={q(event_id, safe='')}")
        found["state_ids"] = (st, sorted(set(r.get("pdu_ids", []) + r.get("auth_chain_ids", [])) & b_ids))
        st, r = remote.fed(hs.fed, "GET", f"/_matrix/federation/v1/state/{q(room_a, safe='')}?event_id={q(event_id, safe='')}")
        found["state"] = (st, [e.get("type") for e in r.get("pdus", []) + r.get("auth_chain", []) if e.get("room_id") == room_b])
        st, r = remote.fed(hs.fed, "GET", f"/_matrix/federation/v1/backfill/{q(room_a, safe='')}?v={q(event_id, safe='')}&limit=20")
        found["backfill"] = (st, [e.get("type") for e in r.get("pdus", []) if e.get("room_id") == room_b])
        st, r = remote.fed(hs.fed, "GET", f"/_matrix/federation/v1/event_auth/{q(room_a, safe='')}/{q(event_id, safe='')}")
        found["event_auth"] = (st, [e.get("type") for e in r.get("auth_chain", []) if e.get("room_id") == room_b])
        return {k: v for k, v in found.items() if v[1]}

    x, result = send([secret], auth, "naming room B's message as a prev event")
    check("error" in result, f"an event in A whose prev_events name an event of B is refused ({result})")
    leaked = leaks(x)
    check(not leaked, f"and nothing of room B comes back through it ({leaked})")

    x2, result = send([latest], auth + [secret], "naming room B's message as an auth event")
    check("error" in result, f"an event in A whose auth_events name an event of B is refused ({result})")
    leaked = leaks(x2)
    check(not leaked, f"and nothing of room B comes back through it ({leaked})")

    ok, result = send([latest], auth, "an ordinary message")
    check(result == {}, f"an ordinary event of the mock's in A is still taken ({result})")
    st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{q(room_a)}/event/{q(ok)}", None, a)
    check(st == 200 and r.get("content", {}).get("body") == "an ordinary message", f"and alice sees it ({st})")

    # Links stored before the fix: the ordinary event made to look like X and X2 at once.
    if BACKEND != "mysql":  # whose foreign key keeps an event to the state of its own room
        [[group]] = query(f"SELECT state_group FROM events WHERE event_id = '{secret}'")
        query(f"UPDATE events SET state_group = {group} WHERE event_id = '{ok}'")
    event = "event_pk" if BACKEND == "mysql" else "event_id"
    query(f"INSERT INTO {base('event_edges')} ({event}, prev_event_id) VALUES ({event_key(ok)}, '{secret}')")
    query(f"INSERT INTO {base('event_auth')} ({event}, auth_event_id) VALUES ({event_key(ok)}, '{secret}')")
    hs.stop()
    hs.start()
    leaked = leaks(ok)
    check(not leaked, f"links into room B stored before the fix lead nowhere ({leaked})")


if __name__ == "__main__":
    main()
