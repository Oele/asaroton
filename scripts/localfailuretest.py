#!/usr/bin/env python3
"""A local failure fails the transaction, not the event (tracker issue 114).

Another server's transaction (`PUT /send/{txnId}`) used to be answered with 200 whatever
happened to it here. An event that met a local error, typically a database pool that timed out,
was reported to its sender as refused, and an EDU that met one was dropped. Neither was sent
again: to-device messages (room keys) were lost for good. And a local error while the server
fetched an event's missing predecessors was incorrectly reported as a refusal by the remote server.

Now a local error fails the whole transaction: 500, nothing noted as received, and the sender
sends it again. On that attempt, what was taken in the first time is not taken
in twice: events that are stored are skipped, and a to-device message whose `message_id` came
before is not delivered again. What is wrong with an event itself (a bad signature, failed auth
rules) is still a 200 with the event's error.

A local error while the key of the sending server is looked up is a 500 too, and no 401: it says
nothing about who asks.

An event or EDU that keeps failing is left out (tracker issue 727), after three failed attempts
and the retry window (`federation.local_failure_retry_secs`, 3 s here), so that it does not hold
up its sender for good. It is counted by itself: Synapse gives what it sends again another
transaction ID after some time. While the database takes no writes nothing is counted, and
everything arrives when it does again: PostgreSQL's default for the database is then read only,
MySQL's schema is, and on SQLite another connection holds the lock for writing.

The failures are made on purpose: a debug build with `ASAROTON_TEST_LOCAL_FAILURES` set fails an
event or EDU marked with `"asaroton_test_fail_locally": N` the first N times, as if the database
had not answered.

The lab: Alice on the homeserver, Bob on a mock server, in one room. Bob's server sends
transactions with marked events and to-device messages for Alice.

Needs what scripts/fedlab.py needs, and a debug build. Takes up to a minute.

Usage: scripts/localfailuretest.py [--keep]
"""
import collections, contextlib, os, re, sqlite3, threading, time, urllib.parse, uuid

from fedlab import BACKEND, SQL_FALSE, SQL_TRUE, base, check, psql, query, run_lab, signed_event, sql_json, wait_for

os.environ["ASAROTON_TEST_LOCAL_FAILURES"] = "1"
MARKER = "asaroton_test_fail_locally"
WINDOW = 3  # federation.local_failure_retry_secs in this lab


@contextlib.contextmanager
def no_writes(hs):
    """The homeserver's database takes no writes in here."""
    if BACKEND == "sqlite":
        with contextlib.closing(sqlite3.connect(hs.sqlite_file, isolation_level=None)) as other:
            other.execute("BEGIN IMMEDIATE")
            yield
        return

    def set_read_only(on):
        if BACKEND == "mysql":
            query(f"ALTER SCHEMA {hs.database} READ ONLY = {on:d}")
            return
        psql(f"ALTER DATABASE {hs.database} SET default_transaction_read_only = {on}")
        psql(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{hs.database}'")

    set_read_only(True)
    try:
        yield
    finally:
        set_read_only(False)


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

    print(f"-- an event that keeps failing is left out, also when each attempt has an ID of its own ({WINDOW} s, three attempts)")
    failures = 3  # of the attempts so far
    stuck, stuck_ev = from_bob({"msgtype": "m.text", "body": "always fails", MARKER: 1000})
    note = f"td-{uuid.uuid4().hex[:8]}"
    began = time.time()
    answers = [send(f"stuck{n}-{uuid.uuid4().hex}", [stuck_ev], [to_device(note)])[0] for n in range(4)]
    quick = time.time() - began < WINDOW - 0.5
    failures += answers.count(500)
    check(answers == [500] * 4 or not quick, f"three failures within the window are not enough: four attempts, four 500s ({answers}, {time.time() - began:.1f} s)")
    time.sleep(max(0.0, began + WINDOW + 0.2 - time.time()))
    txn = f"stuck-{uuid.uuid4().hex}"
    st, r = send(txn, [stuck_ev], [to_device(note)])
    check(st == 200 and "made on purpose" in r.get("pdus", {}).get(stuck, {}).get("error", ""),
          f"after the window: 200, with the event's error ({st}, {r})")
    check(noted(txn) and stored(stuck) is None, f"noted as received, without the event ({stored(stuck)})")
    sync()
    check(seen["to_device"][note] == 1, f"the to-device message in it is delivered, once ({seen['to_device'][note]})")
    lines = hs.log_lines("is left out, so that it holds up its sender no longer")
    check(len(lines) == 1 and stuck in lines[0] and mock.name in lines[0], f"the server says so once, with the sender and the event ({len(lines)})")

    print("-- an event and a to-device message that both keep failing, with others around them")
    before, before_ev = from_bob({"msgtype": "m.text", "body": "before"})
    fails, fails_ev = from_bob({"msgtype": "m.text", "body": "always fails too", MARKER: 1000}, prev=[before])
    after, after_ev = from_bob({"msgtype": "m.text", "body": "after"}, prev=[before])
    notes = [f"td-{uuid.uuid4().hex[:8]}" for _ in range(3)]
    began, answers = time.time(), []
    while 200 not in answers and len(answers) < 20:
        st, r = send(f"two{len(answers)}-{uuid.uuid4().hex}", [before_ev, fails_ev, after_ev],
                     [to_device(notes[0]), to_device(notes[1], fail=1000), to_device(notes[2])])
        answers.append(st)
        time.sleep(0.5)
    failures += answers.count(500)
    results = r.get("pdus", {})
    check(set(answers[:-1]) == {500} and answers[-1] == 200 and time.time() - began > WINDOW, f"answered with 200 in the end ({answers})")
    check((results.get(before), results.get(after)) == ({}, {}) and "made on purpose" in results.get(fails, {}).get("error", ""),
          f"with an error for the event that fails ({results})")
    latest[:] = [after]
    sync()
    got = [seen["timeline"][e] for e in (before, fails, after)], [seen["to_device"][n] for n in notes]
    check(got == ([1, 0, 1], [1, 0, 1]), f"Alice gets the others once each ({got})")

    print("-- the key of the sender cannot be read")
    asked, asked_ev = from_bob({"msgtype": "m.text", "body": "who is this"})
    keys, away = base("remote_server_keys"), base("keys_out_of_reach")
    told = len(hs.log_lines("internal error"))
    query(f"ALTER TABLE {keys} RENAME TO {away}")
    st, r = send(f"key-{uuid.uuid4().hex}", [asked_ev])
    query(f"ALTER TABLE {away} RENAME TO {keys}")
    check((st, r) == (500, {"errcode": "M_UNKNOWN", "error": "The homeserver could not complete this request."}),
          f"that is an error of this server, not of the one that asks ({st}, {r})")
    check(len(hs.log_lines("internal error")) == told + 1, "which the log tells")
    st, r = send(f"key-{uuid.uuid4().hex}", [asked_ev])
    check((st, r.get("pdus")) == (200, {asked: {}}), f"sent again, it is taken in ({st}, {r})")
    latest[:] = [asked]

    print("-- a database that takes no writes, for longer than the window")
    waits, waits_ev = from_bob({"msgtype": "m.text", "body": "written in an outage"})
    note = f"td-{uuid.uuid4().hex[:8]}"
    began, answers = time.time(), []

    def attempt():
        st, _ = send(f"outage-{uuid.uuid4().hex}", [waits_ev], [to_device(note)])
        answers.append((st, round(time.time() - began, 1)))

    with no_writes(hs):
        for _ in range(2):
            attempts = [threading.Thread(target=attempt) for _ in range(4)]
            for one in attempts:
                one.start()
            for one in attempts:
                one.join()
            time.sleep(max(0.0, began + WINDOW + 0.5 - time.time()))
    failures += len(answers)
    check([st for st, _ in answers] == [500] * 8, f"every attempt is answered with 500 ({answers})")
    check(hs.log_lines("the database takes no writes"), "since the database takes no writes")

    def arrives():
        attempt()
        return answers[-1][0] == 200

    check(wait_for(arrives, 30), f"when it does again, the transaction is taken in ({answers[8:]})")
    failures += len(answers) - 9
    latest[:] = [waits]
    sync()
    check((seen["timeline"][waits], seen["to_device"][note]) == (1, 1),
          f"and nothing is lost ({seen['timeline'][waits]}, {seen['to_device'][note]})")

    print("-- the log")
    failed = hs.log_lines("an incoming transaction failed on a local error")
    check(len(failed) == failures, f"one warning per failed attempt ({len(failed)} of {failures})")
    check(all(mock.name in l and "txn_id=" in l and "error=" in l for l in failed), "each with the sender, the transaction and the error")
    check(not hs.log_lines("missing predecessors after backfill"), "no event refused for want of its prev events")


if __name__ == "__main__":
    run_lab(["mock"], run, f"local_failure_retry_secs = {WINDOW}")
