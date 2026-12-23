#!/usr/bin/env python3
"""A local failure fails the transaction, not the event (tracker issue 114).

Another server's transaction (`PUT /send/{txnId}`) used to be answered with 200 whatever
happened to it here. An event that met a local error, typically a database pool that timed out,
was reported to its sender as refused, and an EDU that met one was dropped. Neither was sent
again: to-device messages (room keys) were lost for good. And a local error while the server
fetched an event's missing predecessors was incorrectly reported as a refusal by the remote server.

Now a local error fails the whole transaction: 500, nothing noted as received, and the sender
sends it again under the same ID. On that attempt, what was taken in the first time is not taken
in twice: events that are stored are skipped, and a to-device message whose `message_id` came
before is not delivered again. What is wrong with an event itself (a bad signature, failed auth
rules) is still a 200 with the event's error. And a transaction that keeps failing is taken in
without what fails, after three failed attempts and the retry window
(`federation.local_failure_retry_secs`, 3 s here), so that it does not hold up its sender for
good.

The failures are made on purpose: a debug build with `ASAROTON_TEST_LOCAL_FAILURES` set fails an
event or EDU marked with `"asaroton_test_fail_locally": N` the first N times, as if the database
had not answered.

The lab: Alice on the homeserver, Bob on a mock server, in one room. Bob's server sends
transactions with marked events and to-device messages for Alice.

Needs what scripts/fedlab.py needs, and a debug build. Takes about fifteen seconds.

Usage: scripts/localfailuretest.py [--keep]
"""
import collections, os, re, time, urllib.parse, uuid

from fedlab import SQL_FALSE, SQL_TRUE, check, query, run_lab, signed_event, sql_json

os.environ["ASAROTON_TEST_LOCAL_FAILURES"] = "1"
MARKER = "asaroton_test_fail_locally"
WINDOW = 3  # federation.local_failure_retry_secs in this lab


def run(hs, peers):
    mock = peers["mock"]
    q = urllib.parse.quote
    if not hs.log_lines("ASAROTON_TEST_LOCAL_FAILURES is set:"):
        raise SystemExit(f"the server makes no failures on purpose: this test needs a debug build (see {hs.log})")
    alice, token = hs.register("alice")
    st, created = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11", "name": "Local failures"}, token)
    assert st == 200, created
    room_id = created["room_id"]
    room = f"/_matrix/client/v3/rooms/{q(room_id)}"
    bob = mock.join(hs.fed, room_id, "bob")
    st, state = hs.req("GET", f"{room}/state", None, token)
    assert st == 200, state
    ids = {(e["type"], e["state_key"]): e["event_id"] for e in state}
    auth = [ids[("m.room.create", "")], ids[("m.room.power_levels", "")], ids[("m.room.member", bob)]]
    st, sent = hs.req("PUT", f"{room}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "anchor"}, token)
    assert st == 200, sent
    latest = [sent["event_id"]]
    clock = [int(time.time() * 1000)]
    depth = [100]

    def from_bob(content, kind="m.room.message", prev=None, state_key=None):
        """An event of Bob's, built on `prev` (else on the latest event); not sent yet."""
        clock[0] += 1000
        depth[0] += 1
        ev = {"type": kind, "room_id": room_id, "sender": bob, "content": content, "auth_events": auth,
              "prev_events": prev or latest[:], "depth": depth[0], "origin_server_ts": clock[0]}
        if state_key is not None:
            ev["state_key"] = state_key
        return signed_event(mock.name, mock.key, "ed25519:k1", ev)

    def to_device(n, fail=0):
        """An m.direct_to_device EDU for Alice's devices, recognised by `n`."""
        content = {"n": n}
        if fail:
            content[MARKER] = fail
        return {"edu_type": "m.direct_to_device", "content": {
            "sender": bob, "type": "m.test.local", "message_id": n, "messages": {alice: {"*": content}}}}

    def send(txn, pdus=(), edus=()):
        return mock.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{txn}",
                        {"origin": mock.name, "origin_server_ts": clock[0], "pdus": list(pdus), "edus": list(edus)})

    def noted(txn):
        return query(f"SELECT count(*) FROM federation_received_transactions WHERE transaction_id = '{txn}'")[0][0] == "1"

    def stored(event_id):
        """(outlier, rejected) of a stored event, or None."""
        rows = query(f"SELECT outlier, rejected FROM events WHERE event_id = '{event_id}'")
        return tuple(rows[0]) if rows else None

    # What Alice's device has been given so far, over all syncs.
    seen = {"since": None, "timeline": collections.Counter(), "to_device": collections.Counter()}

    def sync():
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0" + (f"&since={q(seen['since'])}" if seen["since"] else ""), None, token)
        assert st == 200, r
        seen["since"] = r["next_batch"]
        for e in r.get("rooms", {}).get("join", {}).get(room_id, {}).get("timeline", {}).get("events", []):
            seen["timeline"][e["event_id"]] += 1
        for e in r.get("to_device", {}).get("events", []):
            if e["type"] == "m.test.local":
                seen["to_device"][e["content"]["n"]] += 1

    sync()

    print("-- an event that fails once, with a to-device message in the same transaction")
    failing, ev = from_bob({"msgtype": "m.text", "body": "fails once", MARKER: 1})
    txn, note = f"once-{uuid.uuid4().hex}", f"td-{uuid.uuid4().hex[:8]}"
    st, r = send(txn, [ev], [to_device(note)])
    check(st == 500 and r.get("errcode") == "M_UNKNOWN", f"the transaction is answered with 500 M_UNKNOWN ({st}, {r})")
    check(not noted(txn), "and not noted as received")
    check(stored(failing) is None, f"the event is not stored ({stored(failing)})")
    st, r = send(txn, [ev], [to_device(note)])
    check(st == 200 and r.get("pdus") == {failing: {}}, f"sent again, it is taken in ({st}, {r})")
    check(noted(txn), "and noted as received")
    check(stored(failing) == (SQL_FALSE, SQL_FALSE), f"the event is stored, in the timeline ({stored(failing)})")
    latest[:] = [failing]
    st, r = send(txn, [ev], [to_device(note)])
    check(st == 200 and r.get("pdus") == {failing: {}}, f"a third time it gets the answer it got ({st}, {r})")
    sync()
    check(seen["timeline"][failing] == 1, f"Alice sees the event once ({seen['timeline'][failing]})")
    check(seen["to_device"][note] == 1, f"and gets the to-device message once ({seen['to_device'][note]})")

    print("-- a to-device message taken in by an attempt that failed is not taken in again")
    first, second = f"td-{uuid.uuid4().hex[:8]}", f"td-{uuid.uuid4().hex[:8]}"
    txn = f"edus-{uuid.uuid4().hex}"
    st, r = send(txn, [], [to_device(first), to_device(second, fail=1)])
    check(st == 500, f"the second message fails, and so does the transaction ({st}, {r})")
    taken = query(f"SELECT count(*) FROM to_device_messages WHERE {sql_json('content', 'n')} = '{first}'")[0][0]
    check(taken == "1", f"the first was taken in all the same ({taken})")
    st, r = send(txn, [], [to_device(first), to_device(second, fail=1)])
    check(st == 200, f"sent again, the transaction is taken in ({st}, {r})")
    sync()
    check((seen["to_device"][first], seen["to_device"][second]) == (1, 1),
          f"Alice gets each message once ({seen['to_device'][first]}, {seen['to_device'][second]})")
    rows = query(f"SELECT count(*) FROM federation_received_to_device WHERE message_id IN ('{first}', '{second}')")[0][0]
    check(rows == "2", f"both message IDs are noted ({rows})")
    # The same message in a new transaction (a sender that lost track of its 200) is not
    # delivered again either.
    st, r = send(f"again-{uuid.uuid4().hex}", [], [to_device(first)])
    sync()
    check(st == 200 and seen["to_device"][first] == 1, f"nor in another transaction ({st}, {seen['to_device'][first]})")

    print("-- a local failure while fetching a missing prev event")
    gap, gap_ev = from_bob({"msgtype": "m.text", "body": "fetched, fails once", MARKER: 1})
    pushed, pushed_ev = from_bob({"msgtype": "m.text", "body": "pushed after the gap"}, prev=[gap])
    asked = []

    def missing_events(handler, m, body):
        asked.append(body)
        handler.answer(200, {"events": [gap_ev]})

    mock.put_routes.append((re.compile(r"/_matrix/federation/v1/get_missing_events/"), missing_events))
    txn = f"gap-{uuid.uuid4().hex}"
    st, r = send(txn, [pushed_ev])
    check(asked and st == 500, f"the missing event is fetched, fails, and the transaction with it ({len(asked)} asked, {st}, {r})")
    check("missing predecessors after backfill" not in str(r) and not noted(txn), "rather than the pushed event being refused for want of it")
    st, r = send(txn, [pushed_ev])
    check(st == 200 and r.get("pdus") == {pushed: {}}, f"sent again, the pushed event is taken in ({st}, {r})")
    check((stored(gap), stored(pushed)) == ((SQL_FALSE, SQL_FALSE), (SQL_FALSE, SQL_FALSE)), f"both are stored, in the timeline ({stored(gap)}, {stored(pushed)})")
    latest[:] = [pushed]
    sync()
    check(seen["timeline"][gap] == 1 and seen["timeline"][pushed] == 1, f"Alice sees both once ({seen['timeline'][gap]}, {seen['timeline'][pushed]})")

    print("-- what is wrong with an event itself is no local failure")
    forged, forged_ev = from_bob({"msgtype": "m.text", "body": "signed"})
    forged_ev["signatures"][mock.name]["ed25519:k1"] = mock.sign({"something": "else"})
    unauthorised, unauthorised_ev = from_bob({"users": {bob: 100}}, kind="m.room.power_levels", state_key="")
    txn = f"refused-{uuid.uuid4().hex}"
    st, r = send(txn, [forged_ev, unauthorised_ev])
    errors = {k: v.get("error", "") for k, v in r.get("pdus", {}).items()}
    check(st == 200 and "signature" in errors.get(forged, ""), f"a bad signature: 200, with the event's error ({st}, {errors.get(forged)})")
    check(errors.get(unauthorised) == "" and stored(unauthorised) == (SQL_FALSE, SQL_TRUE),
          f"failed auth rules: 200, and the event kept as rejected ({errors.get(unauthorised)!r}, {stored(unauthorised)})")
    check(noted(txn), "the transaction is noted as received")

    print(f"-- a transaction that keeps failing is taken in without what fails ({WINDOW} s, three attempts)")
    stuck, stuck_ev = from_bob({"msgtype": "m.text", "body": "always fails", MARKER: 1000})
    note = f"td-{uuid.uuid4().hex[:8]}"
    txn = f"stuck-{uuid.uuid4().hex}"
    began = time.time()
    answers = [send(txn, [stuck_ev], [to_device(note)])[0] for _ in range(4)]
    quick = time.time() - began < WINDOW - 0.5
    check(answers == [500] * 4 or not quick, f"three failures within the window are not enough: four attempts, four 500s ({answers}, {time.time() - began:.1f} s)")
    time.sleep(max(0.0, began + WINDOW + 0.2 - time.time()))
    st, r = send(txn, [stuck_ev], [to_device(note)])
    check(st == 200 and "made on purpose" in r.get("pdus", {}).get(stuck, {}).get("error", ""),
          f"after the window: 200, with the event's error ({st}, {r})")
    check(noted(txn) and stored(stuck) is None, f"noted as received, without the event ({stored(stuck)})")
    sync()
    check(seen["to_device"][note] == 1, f"the to-device message in it is delivered, once ({seen['to_device'][note]})")
    lines = hs.log_lines("taken in without what fails")
    check(len(lines) == 1 and txn in lines[0] and mock.name in lines[0], f"the server says so once, with the sender and the transaction ({len(lines)})")

    print("-- the log")
    failed = hs.log_lines("an incoming transaction failed on a local error")
    expected = 3 + answers.count(500)
    check(len(failed) == expected, f"one warning per failed attempt ({len(failed)} of {expected})")
    check(all(mock.name in l and "txn_id=" in l and "error=" in l for l in failed), "each with the sender, the transaction and the error")
    check(not hs.log_lines("missing predecessors after backfill"), "no event refused for want of its prev events")


if __name__ == "__main__":
    run_lab(["mock"], run, f"local_failure_retry_secs = {WINDOW}")
