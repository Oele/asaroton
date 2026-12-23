#!/usr/bin/env python3
"""Events delivered by a server other than the sender's, end to end.

When a user of server C joins a room through resident server B, it is B that passes the join
on to the other servers in the room; C does not. The receiving server has to take such an
event on the strength of its signatures. It does so when the deliverer is itself in the
room, and refuses when it is not. Two servers can use the same transaction ID for the
same event. Each must still get its own answer when it retries after a receiver restart.

Needs what scripts/fedlab.py needs. Takes a few seconds.

Usage: scripts/fedrelaytest.py [--keep]
"""
import json, time, urllib.parse, uuid

from fedlab import BACKEND, check, query, run_lab


def run(hs, peers):
    resident, joiner, stranger, other = peers["resident"], peers["joiner"], peers["stranger"], peers["other"]
    alice, token = hs.register("alice")
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, token)
    assert st == 200, created
    room_id = created["room_id"]
    resident.join(hs.fed, room_id, "bob")

    def members():
        st, r = hs.req("GET", f"/_matrix/client/v3/rooms/{urllib.parse.quote(room_id)}/joined_members", None, token)
        assert st == 200 and isinstance(r.get("joined"), dict), (st, r)
        return sorted(r["joined"])

    def deliver(via, event, txn, timestamp):
        body = {"origin": via.name, "origin_server_ts": timestamp, "pdus": [event], "edus": []}
        return via.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{txn}", body)

    # A join of the joiner's user, handed over by the resident server.
    carol, event_id, event = joiner.make_join_event(hs.fed, room_id, "carol")
    st, r = deliver(resident, event, uuid.uuid4().hex, int(time.time() * 1000))
    verdict = r.get("pdus", {}).get(event_id)
    check(st == 200 and verdict == {}, f"a join passed on by a server in the room is accepted ({st} {verdict})")
    check(carol in members(), "and the user is a member")

    # The same from a server that is not in the room.
    dave, event_id, event = other.make_join_event(hs.fed, room_id, "dave")
    txn = uuid.uuid4().hex
    timestamp = int(time.time() * 1000)
    refused = deliver(stranger, event, txn, timestamp)
    st, r = refused
    verdict = r.get("pdus", {}).get(event_id)
    error = verdict.get("error") if isinstance(verdict, dict) else None
    check(st == 200 and r.get("pdus") == {event_id: verdict}
          and isinstance(error, str) and "not in the room" in error,
          f"a join passed on by a server outside the room is refused ({st} {verdict})")
    check(dave not in members(), "and the user is not a member")

    # Dave's own server uses the same transaction ID as the stranger.
    accepted = deliver(other, event, txn, timestamp)
    st, r = accepted
    joined = members()
    check(st == 200 and r.get("pdus") == {event_id: {}} and dave in joined,
          f"the same join from the user's own server is accepted ({st} {r})")

    def stored():
        # PostgreSQL changes xmin even if an upsert writes the same answer again. The other
        # backends have no such mark: there the time of receipt shows a rewritten row.
        written = "xmin::text" if BACKEND == "postgres" else "received_ts"
        return query(f"SELECT origin, {written}, response FROM federation_received_transactions "
                     f"WHERE transaction_id = '{txn}' ORDER BY origin")

    before = stored()
    # The store serializes Rust Result values. Ruma converts them to Matrix JSON for HTTP.
    expected = sorted([(stranger.name, {event_id: {"Err": error}}), (other.name, {event_id: {"Ok": None}})])
    answers = [(origin, json.loads(response)) for origin, _, response in before]
    check(answers == expected, "the receiver stored each server's own answer")
    if answers != expected:
        print(f"stored {answers}, expected {expected}")

    hs.stop()
    hs.start()
    check(members() == joined, "the receiver kept the joined members across restart")
    # Retry in reverse order. The stranger must still get the refusal even though Dave joined.
    for via, answer in [(other, accepted), (stranger, refused)]:
        retry = deliver(via, event, txn, timestamp)
        check(retry == answer, f"{via.name} gets its original answer after restart ({retry})")
    check(stored() == before, "the restart and retries left both stored answers unchanged")
    check(members() == joined, "the retries left room membership unchanged")


if __name__ == "__main__":
    run_lab(["resident", "joiner", "stranger", "other"], run)
