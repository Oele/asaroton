#!/usr/bin/env python3
"""A server that is told to stop finishes what it is working on.

Every deploy stops the server with SIGTERM. It used to end on the spot, with every request
where it was. A request that writes is a row of steps (the event is stored, the room moves on
to it, those who wait are woken, it goes out to other servers, the transaction ID it answers
is noted), and one that was between two of them left the rest undone: the client, which got
no answer, sent it again to the server that came up and had its message in the room twice.

Now the server takes no new connections, answers the requests that wait for news at once,
lets the requests that write finish, also those whose client is gone, and then ends.

The test stops and starts a server a number of times while clients write to it, some of them
hanging up without waiting for the answer, and while two clients wait for news. Each time:
the waiting clients are answered (not cut off), the server ends by itself with exit status 0
well within its time limit and says that every request was finished, and every stored message
has the record of its transaction ID. At the end every message that was not answered is sent
again with the same transaction ID, and each has to be in the room once.

A server that is killed (a crash, a loss of power, a stop that took too long) finishes nothing.
So it is killed a few times too while clients write: also then each stored message has the record
of its transaction ID, because the two are stored together (tracker #470).

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/stoptest.py [--keep]
"""
import json, random, signal, socket, subprocess, threading, time, urllib.parse
from concurrent.futures import ThreadPoolExecutor
from http.client import IncompleteRead

from fedlab import check, query, run_lab, sql_json, wait_for

ROUNDS = 6
KILLS = 8
WRITERS = 8
SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
BODY = sql_json("json", "content", "body")


def cut_off(port, method, path, body, token, after):
    """Send a request and hang up `after` seconds later without reading the answer."""
    data = json.dumps(body).encode()
    head = (
        f"{method} {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nAuthorization: Bearer {token}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(data)}\r\n\r\n"
    )
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=2)
    except OSError:
        return False
    try:
        s.sendall(head.encode() + data)
        time.sleep(after)
    except OSError:
        return False
    finally:
        s.close()
    return True


def run(hs, peers):
    q = urllib.parse.quote
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat"}, a)
    assert st == 200, r
    room = r["room_id"]
    st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, b)
    assert st == 200, r
    send = lambda txn: f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/{txn}"
    content = lambda txn: {"msgtype": "m.text", "body": txn}

    answered = {}       # transaction ID -> event ID, for the requests that got their answer
    unanswered = set()  # sent, or possibly sent, and no answer
    lock = threading.Lock()
    waits, exits, said, took = [], [], [], []

    for rnd in range(ROUNDS + KILLS):
        kill = rnd >= ROUNDS
        # Carol is in no room, so nothing happens to her and her two syncs really wait.
        st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, c)
        assert st == 200, r
        since = r["next_batch"]
        sliding = {"conn_id": f"stop-{rnd}", "lists": {"all": {"ranges": [[0, 9]], "timeline_limit": 5, "required_state": []}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout=0", sliding, c)
        assert st == 200, r
        pos = r["pos"]
        stopped_at = None
        before = len(answered)

        def wait(method, path, body):
            asked = time.monotonic()
            st, _ = hs.req(method, path, body, c)
            now = time.monotonic()
            return st, now - asked, now - stopped_at if stopped_at is not None else -1

        going = threading.Event()
        going.set()

        def write(seed):
            rng = random.Random(seed)
            token = (a, b)[seed % 2]
            n = 0
            while going.is_set():
                n += 1
                txn = f"stop-{rnd}-{seed}-{n}"
                if rng.random() < 0.3:
                    # A client that hangs up at once, or a little later.
                    with lock:
                        unanswered.add(txn)
                    if not cut_off(hs.client_port, "PUT", send(txn), content(txn), token, rng.uniform(0, 0.004)):
                        assert stopped_at is not None, f"{txn} could not be sent before shutdown"
                        return
                    continue
                try:
                    st, r = hs.req("PUT", send(txn), content(txn), token)
                except (OSError, IncompleteRead):
                    # The server may close a connection as it stops accepting work.
                    if stopped_at is None:
                        raise
                    with lock:
                        unanswered.add(txn)
                    return
                assert st == 200, (txn, st, r)
                with lock:
                    answered[txn] = r["event_id"]

        with ThreadPoolExecutor(WRITERS + 2) as pool:
            if not kill:
                sync = pool.submit(wait, "GET", f"/_matrix/client/v3/sync?timeout=25000&since={q(since)}", None)
                sliding_sync = pool.submit(wait, "POST", f"{SLIDING}?timeout=25000&pos={pos}", sliding)
            try:
                writers = [pool.submit(write, rnd * 100 + n) for n in range(WRITERS)]
                time.sleep(random.Random(rnd).uniform(0.6, 1.0))
                # On a busy disk a second can pass without an answer.
                wait_for(lambda: len(answered) >= before + 10, 20, 0.01)
                proc = hs.proc
                stopped_at = time.monotonic()
                proc.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
                try:
                    exits.append(proc.wait(30))
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    exits.append("killed after 30 s")
                took.append(time.monotonic() - stopped_at)
            finally:
                going.clear()
            for writer in writers:
                writer.result()
            if not kill:
                waits.append({"sync": sync.result(), "sliding sync": sliding_sync.result()})
        assert len(answered) > before, f"no acknowledged writes in round {rnd}"
        if not kill:
            said.append(len(hs.log_lines("stopped: every request was finished")))
        hs.proc = None
        hs.start()
        if rnd == ROUNDS - 1:
            # Before the kills: a commit under way when its server is killed can land after the
            # next one looked.
            forks = int(query("SELECT count(*) FROM (SELECT prev_event_id FROM event_edges GROUP BY 1 HAVING count(*) > 1) AS forked")[0][0])

    print(f"-- {ROUNDS} stops, each with {WRITERS} clients writing and two waiting for news")
    check(all(e == 0 for e in exits[:ROUNDS]), f"the server ends by itself, with exit status 0 ({exits[:ROUNDS]})")
    longest = max(took[:ROUNDS])
    check(longest < 2, f"well within its time limit of five seconds (the longest took {longest:.2f} s)")
    check(said == list(range(1, ROUNDS + 1)), f"and says each time that every request was finished ({said})")
    for name in ("sync", "sliding sync"):
        got = [w[name] for w in waits]
        check(all(st == 200 for st, _, _ in got), f"a {name} that waits is answered, not cut off ({[st for st, _, _ in got]})")
        check(all(waited > 0.5 and 0 <= after < 2 for _, waited, after in got),
              f"having waited until the stop, within two seconds of it ({', '.join(f'{waited:.2f}/{after:.3f}' for _, waited, after in got)})")

    check(forks == 0, f"the room is one line of events ({forks} events have two that follow them)")

    print(f"-- and {KILLS} times the server is killed while they write")
    check(all(e == -signal.SIGKILL for e in exits[ROUNDS:]), f"it finishes nothing ({exits[ROUNDS:]})")
    stored = dict(query(f"SELECT {BODY}, event_id FROM events WHERE event_type = 'm.room.message' AND {BODY} LIKE 'stop-%'"))
    bare = query(f"SELECT {BODY} FROM events e WHERE event_type = 'm.room.message' AND {BODY} LIKE 'stop-%' AND NOT EXISTS (SELECT 1 FROM event_txn_ids t WHERE t.txn_id = 'event:' || e.event_id)")
    # Enough to have met the stops at work; how many depends on what else the machine does.
    check(len(answered) > 10 * (ROUNDS + KILLS), f"the clients got a good many messages through ({len(answered)} answered, {len(unanswered)} not, {len(stored)} stored)")
    check(not bare, f"every stored message has the record of its transaction ID ({len(bare)} without: {bare[:3]})")
    lost = [txn for txn, event_id in answered.items() if stored.get(txn) != event_id]
    check(not lost, f"every message that was answered is in the room ({len(lost)} are not)")

    print(f"-- the {len(unanswered)} messages without an answer are sent again")
    again = {}
    for txn in sorted(unanswered):
        # By the client that sent it the first time: a transaction ID is a device's own.
        seed = int(txn.split("-")[2])
        st, r = hs.req("PUT", send(txn), content(txn), (a, b)[seed % 2])
        assert st == 200, (st, r)
        again[txn] = r["event_id"]
    copies = {}
    for txn, event_id in query(f"SELECT {BODY}, event_id FROM events WHERE event_type = 'm.room.message' AND {BODY} LIKE 'stop-%'"):
        copies.setdefault(txn, []).append(event_id)
    wrong = [(txn, copies.get(txn)) for txn, event_id in again.items() if copies.get(txn) != [event_id]]
    check(again and not wrong, f"each of them is in the room once, and that is what the second attempt was answered with ({len(wrong)} are not: {wrong[:2]})")
    before = sum(1 for txn in again if txn in stored)
    print(f"   ({before} of them had been stored by the first attempt, {len(again) - before} had not)")


if __name__ == "__main__":
    run_lab(["peer"], run)
