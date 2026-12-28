#!/usr/bin/env python3
"""Requests that are cut off halfway leave nothing half done.

A client that goes away in the middle of a request used to take the request down with it: the
server stopped working on it wherever it was. Two things went wrong with that.

Where it was could be between the steps of a write. An event was stored, and the room did not
move on to it, nobody was woken, and the transaction ID it answers was not noted: the client
that tried again got its message twice. Requests that write are now seen through to the end,
and a second attempt waits for the first.

And where it was could be right after BEGIN went to the database. sqlx 0.9.0 then gave the
connection back to the pool inside that transaction, and what the next user wrote on it was
acknowledged and not there for any other connection. That hole is closed in the store, and
the test for it is there (a_call_dropped_while_its_transaction_begins_leaves_the_connection_
clean): the requests that can still be dropped here, the ones that wait for news, begin no
transaction. What this test would notice is that hole coming back together with writes that
can be dropped again.

The test cuts a few thousand requests off after zero to some milliseconds, most of them
writing, some waiting for news, and then looks at what is left: no connection of the server
inside a transaction, every stored message with the record of its transaction ID, the room
one line of events, and no word from the database about a transaction that was already or no
longer in progress. Then it cuts messages off while the database makes them wait, and all of
them have to be there. Then it cuts requests off and tries them again at once with the same
transaction ID: a message, a redaction, a to-device message and a delayed event each have to
be there once. So does what another server sends in a transaction that arrives twice at the
same time. The lab records each insert and update of the stored federation answer so a
second write cannot hide behind an unchanged result. Finally, it reads acknowledged writes
over another connection.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/droppedrequesttest.py [--keep]
"""
import contextlib, json, random, socket, sqlite3, struct, threading, time, urllib.parse, uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

from fedlab import BACKEND, DATABASE, base, check, create_trigger, lab_table, on_postgres, query, run_lab, sql_json, wait_for

THREADS = 8
ROUNDS = 600        # requests per thread
LONGEST = 0.006     # a request is cut off at most this many seconds after it was sent
WAITING = 8         # messages that are cut off while they wait for the database
AGAIN = 400         # requests that are cut off and tried again at once
TWICE = 100         # transactions of another server that arrive twice at the same time
AFTERWARDS = 300    # acknowledged writes that are read back
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
DELAYED = "/_matrix/client/unstable/org.matrix.msc4140"
BODY = sql_json("json", "content", "body")


def raw(method, path, body, token, host):
    data = json.dumps(body).encode()
    head = (
        f"{method} {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(data)}\r\n\r\n"
    )
    return head.encode() + data


def cut_off(port, request, after, reset=False):
    """Send a request and hang up `after` seconds later without reading the answer."""
    s = socket.create_connection(("127.0.0.1", port), timeout=30)
    try:
        s.sendall(request)
        time.sleep(after)
        if reset:
            # Without a goodbye: a reset instead of a closed stream.
            s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    finally:
        s.close()


def run_workers(worker):
    """Collect every result so a worker exception fails the lab."""
    with ThreadPoolExecutor(max_workers=THREADS) as workers:
        return list(workers.map(worker, range(THREADS)))


def settle():
    """Wait until the server has worked off what it was sent: no statement running, and the
    number of events the same, twice in a row."""
    seen = [None]

    def quiet():
        busy = "0"  # SQLite has no connections to ask
        if BACKEND == "postgres":
            busy = query("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active'")[0][0]
        elif BACKEND == "mysql":
            busy = query(f"SELECT count(*) FROM information_schema.processlist WHERE db = '{DATABASE}' AND command <> 'Sleep'")[0][0]
        now = (busy, query("SELECT count(*) FROM events")[0][0], query("SELECT count(*) FROM to_device_messages")[0][0])
        before, seen[0] = seen[0], now
        return busy == "0" and now == before

    # The MySQL store takes up to two seconds to give up a connection whose query was dropped,
    # and a request that waits for one shows nowhere: look for longer than that.
    return wait_for(quiet, 90, 2.5 if BACKEND == "mysql" else 0.5)


def hold_events(hs, seconds):
    """Keeps everybody from writing events for so long."""
    if BACKEND == "sqlite":
        with contextlib.closing(sqlite3.connect(hs.sqlite_file, isolation_level=None)) as other:
            other.execute("BEGIN IMMEDIATE")
            time.sleep(seconds)
    elif BACKEND == "mysql":
        query(f"LOCK TABLES {base('events')} READ; SELECT SLEEP({seconds}); UNLOCK TABLES")
    else:
        query(f"BEGIN; LOCK TABLE events IN EXCLUSIVE MODE; SELECT pg_sleep({seconds}); COMMIT")


def cut_off_while_waiting(hs, room, token):
    print(f"-- {WAITING} messages, cut off while the database makes them wait")
    held = threading.Thread(target=hold_events, args=(hs, 3))
    held.start()
    time.sleep(1)
    waiting = [socket.create_connection(("127.0.0.1", hs.client_port), timeout=30) for _ in range(WAITING)]
    for n, s in enumerate(waiting):
        path = f"/_matrix/client/v3/rooms/{urllib.parse.quote(room)}/send/m.room.message/waiting-{n}"
        s.sendall(raw("PUT", path, {"msgtype": "m.text", "body": f"waiting-{n}"}, token, f"127.0.0.1:{hs.client_port}"))
    time.sleep(0.5)
    count = lambda: int(query(f"SELECT count(*) FROM events WHERE event_type = 'm.room.message' AND {BODY} LIKE 'waiting-%'")[0][0])
    before = count()
    for s in waiting:
        s.close()
    held.join()
    check(settle(), "the server works them off")
    after = count()
    check(after == WAITING, f"all of them are in the room ({before} when they were cut off, {after} afterwards)")


def concurrent_retries(hs, peer, carol):
    print(f"-- {TWICE} transactions from another server, each sent twice at the same time")
    # To-device messages have their own deduplication. The response table also has a
    # unique key, so count committed writes in the disposable lab database.
    query("CREATE TABLE lab_response_writes (transaction_id text, operation text)")
    if BACKEND != "postgres":
        for operation in ("INSERT", "UPDATE"):
            create_trigger(f"lab_record_{operation.lower()}", f"AFTER {operation}", "federation_received_transactions",
                           "NEW.transaction_id LIKE 'twice-%'",
                           f"INSERT INTO {lab_table('lab_response_writes')} VALUES (NEW.transaction_id, '{operation}')")
    else:
        query("""
        CREATE FUNCTION lab_record_response() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO lab_response_writes VALUES (NEW.transaction_id, TG_OP);
            RETURN NULL;
        END;
        $$;
        CREATE TRIGGER lab_record_response AFTER INSERT OR UPDATE ON federation_received_transactions
            FOR EACH ROW WHEN (NEW.transaction_id LIKE 'twice-%') EXECUTE FUNCTION lab_record_response();
    """)

    def send(start, txn, body):
        start.wait()
        return peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{txn}", body)

    transactions = [f"twice-{n}" for n in range(TWICE)]
    wrong = []
    with ThreadPoolExecutor(max_workers=2) as workers:
        for txn in transactions:
            edu = {"edu_type": "m.direct_to_device", "content": {
                "sender": f"@x:{peer.name}", "type": "m.test.twice", "message_id": txn,
                "messages": {carol: {"*": {"marker": txn}}}}}
            body = {"origin": peer.name, "origin_server_ts": int(time.time() * 1000), "pdus": [], "edus": [edu]}
            start = threading.Barrier(2, timeout=10)
            pair = [workers.submit(send, start, txn, body) for _ in range(2)]
            answers = [task.result() for task in pair]
            if answers != [(200, {"pdus": {}})] * 2:
                wrong.append((txn, answers))
    check(not wrong, f"both attempts return 200 and an empty PDU result ({len(wrong)} wrong: {wrong[:2]})")

    writes = Counter((txn, op) for txn, op in query("SELECT transaction_id, operation FROM lab_response_writes"))
    expected = Counter((txn, "INSERT") for txn in transactions)
    check(writes == expected, f"one stored response per transaction (missing: {list((expected - writes).items())[:3]}, "
                              f"extra: {list((writes - expected).items())[:3]})")
    stored = query("SELECT origin, transaction_id, response FROM federation_received_transactions "
                   "WHERE transaction_id LIKE 'twice-%'")
    check(sorted(stored) == sorted([peer.name, txn, "{}"] for txn in transactions),
          "the stored results match the sender, transaction IDs and both replies")
    taken_in = dict(query(f"SELECT {sql_json('content', 'marker')}, count(*) FROM to_device_messages "
                          "WHERE event_type = 'm.test.twice' GROUP BY 1"))
    wrong = sorted(set(taken_in.items()) ^ {(txn, "1") for txn in transactions})
    check(not wrong, f"each to-device message taken in once (differences: {wrong[:3]})")


def run(hs, peers):
    q = urllib.parse.quote
    host, port = f"127.0.0.1:{hs.client_port}", hs.client_port
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, a)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, b)
    assert st == 200, r

    # Carol is in no room, so that nothing happens to her and her syncs really wait.
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, c)
    assert st == 200, r
    since = r["next_batch"]
    sliding = {"conn_id": "storm", "lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 5, "required_state": []}}, "extensions": {"to_device": {"enabled": True}, "e2ee": {"enabled": True}}}
    st, r = hs.req("POST", f"{SLIDING}?timeout=0", sliding, c)
    assert st == 200, r
    pos = r["pos"]  # goes in the query; without it the request starts anew and does not wait

    def request(kind, who, token):
        """A request as bytes. Six kinds write, and take the server through a transaction or
        through a statement of its own; the last two wait for news."""
        txn = uuid.uuid4().hex
        return [
            lambda: raw("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{txn}", {"msgtype": "m.text", "body": f"storm-{txn}"}, token, host),
            lambda: raw("PUT", f"/_matrix/client/v3/sendToDevice/m.test.marker/{txn}", {"messages": {bob: {"*": {"marker": txn}}}}, token, host),
            lambda: raw("PUT", f"/_matrix/client/v3/user/{q(who)}/rooms/{q(room)}/account_data/test.dropped", {"n": txn}, token, host),
            lambda: raw("PUT", f"/_matrix/client/v3/rooms/{q(room)}/typing/{q(who)}", {"typing": True, "timeout": 1000}, token, host),
            lambda: raw("POST", "/_matrix/client/v3/keys/upload", {"one_time_keys": {f"curve25519:{txn[:8]}": txn}}, token, host),
            lambda: raw("PUT", f"/_matrix/client/v3/rooms/{q(room)}/state/test.dropped/{txn[:4]}", {"n": txn}, token, host),
            lambda: raw("GET", f"/_matrix/client/v3/sync?timeout=2000&since={q(since)}", {}, c, host),
            lambda: raw("POST", f"{SLIDING}?timeout=2000&pos={pos}", sliding, c, host),
        ][kind]()

    def storm(seed):
        rnd = random.Random(seed)
        who, token = ((alice, a), (bob, b))[seed % 2]
        sent = Counter()
        for _ in range(ROUNDS):
            kind = rnd.randrange(8)
            cut_off(port, request(kind, who, token), rnd.uniform(0, LONGEST), reset=rnd.random() < 0.5)
            sent[kind] += 1
        return sent

    print(f"-- {THREADS * ROUNDS} requests, each cut off within {LONGEST * 1000:.0f} ms")
    started = time.monotonic()
    sent = sum(run_workers(storm), Counter())
    finished = time.monotonic()
    check(sent.total() == THREADS * ROUNDS, f"all {THREADS * ROUNDS} requests were sent ({sent.total()} in {finished - started:.1f} s)")
    check(settle(), f"the server works off what it was sent (waited {time.monotonic() - finished:.1f} s)")

    # A connection that was left inside a transaction stays there. One that is in the middle of
    # a transaction is there for a moment, which is why this asks for a second.
    time.sleep(1.5)
    if BACKEND == "mysql":
        left = query(
            "SELECT p.id, t.trx_started FROM information_schema.innodb_trx t JOIN information_schema.processlist p ON p.id = t.trx_mysql_thread_id"
            f" WHERE p.db = '{DATABASE}' AND p.command = 'Sleep' AND t.trx_started < now() - INTERVAL 2 SECOND"
        )
        check(not left, f"no connection of the server is left inside a transaction ({left})")
    elif on_postgres("no connection of the server is left inside a transaction (pg_stat_activity)"):
        left = query(
            "SELECT pid, state FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()"
            " AND state LIKE 'idle in transaction%' AND state_change < now() - interval '1 second'"
        )
        check(not left, f"no connection of the server is left inside a transaction ({left})")

    # A message that was stored has had all its steps: the note of the transaction ID it
    # answers is the last of them.
    messages = sent[0]
    stored = int(query(f"SELECT count(*) FROM events WHERE event_type = 'm.room.message' AND {BODY} LIKE 'storm-%'")[0][0])
    bare = int(query(f"SELECT count(*) FROM events e WHERE event_type = 'm.room.message' AND {BODY} LIKE 'storm-%' AND NOT EXISTS (SELECT 1 FROM event_txn_ids t WHERE t.txn_id = 'event:' || e.event_id)")[0][0])
    # Nine out of ten on a quiet machine. On a busy one most clients are gone before the server has
    # looked at what they sent: 49 of 619 were left beside 32 programs that never rest.
    check(stored >= min(10, messages // 2), f"some of the messages that were cut off are in the room all the same ({stored} of {messages})")
    check(bare == 0, f"and each of them has the record of its transaction ID ({bare} without)")
    forks = int(query("SELECT count(*) FROM (SELECT prev_event_id FROM event_edges GROUP BY 1 HAVING count(*) > 1) AS forked")[0][0])
    check(forks == 0, f"the room is one line of events: none has two that follow it ({forks})")
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": "after the storm"}, a)
    check(st == 200, f"a message sent afterwards is accepted ({st})")

    cut_off_while_waiting(hs, room, a)

    print(f"-- {AGAIN} requests, each cut off and tried again at once with the same transaction ID")
    rounds, extra = divmod(AGAIN, THREADS)
    retries = [range(rounds + (seed < extra)) for seed in range(THREADS)]
    # Events to redact, sent beforehand.
    targets = {}
    for seed, batch in enumerate(retries):
        for n in batch:
            if n % 4 == 1:
                st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/target-{seed}-{n}", {"msgtype": "m.text", "body": "to be redacted"}, (a, b)[seed % 2])
                assert st == 200, r
                targets[f"again-{seed}-{n}"] = r["event_id"]

    def again(seed):
        rnd = random.Random(1000 + seed)
        token = (a, b)[seed % 2]
        answers = {}
        for n in retries[seed]:
            txn = f"again-{seed}-{n}"
            method, path, body = [
                ("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{txn}", {"msgtype": "m.text", "body": txn}),
                ("PUT", f"/_matrix/client/v3/rooms/{q(room)}/redact/{q(targets.get(txn, ''))}/{txn}", {"reason": txn}),
                ("PUT", f"/_matrix/client/v3/sendToDevice/m.test.again/{txn}", {"messages": {carol: {"*": {"marker": txn}}}}),
                ("PUT", f"{DELAYED}/rooms/{q(room)}/delayed_event/m.room.message/{txn}", {"delay_ms": 3600000, "content": {"msgtype": "m.text", "body": txn}}),
            ][n % 4]
            cut_off(port, raw(method, path, body, token, host), rnd.uniform(0, LONGEST))
            st, r = hs.req(method, path, body, token)
            answers[txn] = (n % 4, r.get("event_id") or r.get("delay_id") or "") if st == 200 else (n % 4, f"{st} {r}")
        return answers

    answers = {}
    for batch in run_workers(again):
        answers.update(batch)
    check(settle(), "the server works off the retried requests")
    failed = {txn: answer for txn, (_, answer) in answers.items() if " " in answer}
    check(len(answers) == AGAIN and not failed, f"every second attempt is answered ({len(answers)} of {AGAIN}, {len(failed)} failed: {list(failed.items())[:2]})")
    of = lambda kind: sorted(txn for txn, (k, _) in answers.items() if k == kind)

    def once(what, kind, rows, answered=True):
        """`rows` are (transaction ID, what is there for it) pairs: one for each request of
        this kind, and where there is an answer to compare, the one it was answered with."""
        there = {}
        for txn, thing in rows:
            there.setdefault(txn, []).append(thing)
        wrong = [txn for txn in of(kind) if len(there.get(txn, [])) != 1 or (answered and there[txn][0] != answers[txn][1])]
        check(of(kind) and not wrong, f"{what} ({len(of(kind))} of them, {len(wrong)} not: {[(t, there.get(t), answers[t][1]) for t in wrong[:2]]})")

    once("each message is in the room once, and that is the one the second attempt was answered with", 0,
         query(f"SELECT {BODY}, event_id FROM events WHERE event_type = 'm.room.message' AND {BODY} LIKE 'again-%'"))
    redacted = dict((event_id, txn) for txn, event_id in targets.items())
    once("each redaction likewise", 1,
         [(redacted.get(target), event_id) for target, event_id in query(f"SELECT {sql_json('json', 'content', 'redacts')}, event_id FROM events WHERE event_type = 'm.room.redaction'")])
    once("each to-device message is waiting for its device once", 2,
         query(f"SELECT {sql_json('content', 'marker')}, stream_id FROM to_device_messages WHERE event_type = 'm.test.again'"), answered=False)
    once("each delayed event is scheduled once, under the ID the second attempt was answered with", 3,
         # A transaction ID counts within its room and event type, which are stored with it.
         [(txn.rsplit(":", 1)[-1], delay_id) for txn, delay_id in query("SELECT txn_id, delay_id FROM delayed_events")])

    concurrent_retries(hs, peers["peer"], carol)

    print(f"-- {AFTERWARDS} writes that are answered, read back over another connection")
    for n in range(AFTERWARDS):
        st, r = hs.req("PUT", f"/_matrix/client/v3/user/{q(alice)}/account_data/test.visible.{n}", {"n": n}, a)
        assert st == 200, r
    there = int(query("SELECT count(*) FROM account_data WHERE data_type LIKE 'test.visible.%'")[0][0])
    check(there == AFTERWARDS, f"all of them are there ({there} of {AFTERWARDS})")

    already = hs.log_lines("there is already a transaction in progress")
    check(not already, f"the database never said a transaction was already in progress ({len(already)} times)")
    none = hs.log_lines("there is no transaction in progress")
    check(not none, f"nor that there was none to end ({len(none)} times)")
    errors = [l for l in hs.log_lines(" ERROR ")]
    check(not errors, f"and the server logged no error ({len(errors)}: {[e.strip()[:160] for e in errors[:3]]})")


if __name__ == "__main__":
    run_lab(["peer"], run)
