#!/usr/bin/env python3
"""The device that sent an event gets its transaction ID back, even from a sync woken at once.

A send stored the event and woke the waiting syncs before it saved the client's transaction ID.
A sync that woke fast enough served the sender's own event without `unsigned.transaction_id`, so
the client showed its local echo and the server's copy side by side (seen in a Smaltino web test
against the lab, once in three runs).

Ada's first device waits in a sync (classic `/sync`, then sliding sync) while the same device
sends a message; the sync must answer with the event and her transaction ID. Each kind runs
ROUNDS times, to give the race its chance. Then her second device must see the last five messages
without a transaction ID (it did not send them), and a redaction sent with a transaction ID
comes back with it too.

A delayed event (MSC4140) has the same trap: it was stored first and its delay ID after it. Ada's
device waits for ROUNDS of them in each kind of sync, and each must come with its `delay_id` and
without a transaction ID, which the client never gave.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/txnechotest.py [--keep]
"""
import threading
import urllib.parse
import uuid
from concurrent.futures import ThreadPoolExecutor

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
ROUNDS = 40
WAIT_MS = 10000
TIMELINE_LIMIT = 5


def run(hs, peers):
    ada, a = hs.register("ada")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ada"}, "password": "pwpwpwpw"})
    assert st == 200 and r["user_id"] == ada
    a2 = r["access_token"]
    assert a2 != a
    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"name": "echo"}, a)
    assert st == 200, r
    room = r["room_id"]
    q = urllib.parse.quote(room)

    def send(txn, body):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q}/send/m.room.message/{txn}", {"msgtype": "m.text", "body": body}, a)
        assert st == 200, r
        return r["event_id"]

    def classic(since, token):
        path = "/_matrix/client/v3/sync?timeout=" + str(WAIT_MS) + (f"&since={since}" if since else "")
        st, r = hs.req("GET", path, None, token)
        assert st == 200, r
        events = r.get("rooms", {}).get("join", {}).get(room, {}).get("timeline", {}).get("events", [])
        return r["next_batch"], events

    def sliding(pos, token, conn):
        body = {"conn_id": conn, "lists": {"all": {"ranges": [[0, 5]], "timeline_limit": TIMELINE_LIMIT, "required_state": []}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout={WAIT_MS}" + (f"&pos={pos}" if pos else ""), body, token)
        assert st == 200, r
        return r["pos"], r.get("rooms", {}).get(room, {}).get("timeline", [])

    sent = set()

    def echo(poll, pos, submit, txn, event_type):
        """Check the response to this send before advancing to the next one."""
        started = threading.Event()

        def wait():
            started.set()
            return poll(pos)

        with ThreadPoolExecutor(max_workers=1) as pool:
            response = pool.submit(wait)
            started.wait()
            event_id = submit()
            pos, events = response.result()
        matches = [e for e in events if e.get("event_id") == event_id]
        if not matches:
            # The poll can wake for another reason or finish before the send.
            pos, events = poll(pos)
            matches = [e for e in events if e.get("event_id") == event_id]

        problem = None
        if not isinstance(event_id, str) or not event_id:
            problem = "invalid event ID"
        elif event_id in sent:
            problem = "reused event ID"
        elif len(matches) != 1:
            problem = f"{len(matches)} copies"
        elif matches[0].get("sender") != ada or matches[0].get("type") != event_type:
            problem = "wrong sender or event type"
        elif matches[0].get("unsigned", {}).get("transaction_id") != txn:
            problem = "missing or wrong transaction ID"
        sent.add(event_id)
        return pos, event_id, problem

    def race(kind, poll):
        pos, _ = poll(None)
        ids, problems = [], []
        for i in range(ROUNDS):
            txn = f"{kind}-{i}-{uuid.uuid4().hex[:8]}"
            pos, event_id, problem = echo(poll, pos, lambda: send(txn, f"{kind} {i}"), txn, "m.room.message")
            ids.append(event_id)
            if problem:
                problems.append((i, problem))
        detail = f", first errors by round: {problems[:5]}" if problems else ""
        check(not problems, f"{kind}: one echo with the right transaction ID per send ({ROUNDS} rounds{detail})")
        return ids

    race("classic", lambda p: classic(p, a))
    messages = race("sliding", lambda p: sliding(p, a, "echo"))

    # Ada's second device did not send them: no transaction ID there.
    _, events = sliding(None, a2, "other")
    expected = messages[-TIMELINE_LIMIT:]
    check([e.get("event_id") for e in events] == expected
          and all(e.get("sender") == ada and e.get("type") == "m.room.message"
                  and "transaction_id" not in e.get("unsigned", {}) for e in events),
          f"the other device gets the last {len(expected)} messages in order without transaction IDs")

    # A redaction sent with a transaction ID echoes it as well.
    pos, _ = sliding(None, a, "redact")
    target = send(f"target-{uuid.uuid4().hex[:8]}", "to be redacted")
    assert target not in sent
    sent.add(target)
    pos, _ = sliding(pos, a, "redact")
    txn = f"redact-{uuid.uuid4().hex[:8]}"

    def redact():
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q}/redact/{urllib.parse.quote(target)}/{txn}", {"reason": "test"}, a)
        assert st == 200, r
        return r["event_id"]

    _, _, problem = echo(lambda p: sliding(p, a, "redact"), pos, redact, txn, "m.room.redaction")
    check(problem is None, f"one redaction echo with its transaction ID ({problem or 'matched'})")

    def delayed(kind, poll):
        pos, _ = poll(None)
        problems = []
        for i in range(ROUNDS):
            body = f"delayed {kind} {i}"
            st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q}/send/m.room.message/{uuid.uuid4().hex}?org.matrix.msc4140.delay=30", {"msgtype": "m.text", "body": body}, a)
            assert st == 200, r
            found = None
            for _ in range(5):
                pos, events = poll(pos)
                found = next((e for e in events if e["content"].get("body") == body), None)
                if found:
                    break
            unsigned = found.get("unsigned", {}) if found else {}
            if unsigned.get("delay_id") != r["delay_id"] or "transaction_id" in unsigned:
                problems.append((i, {k: unsigned.get(k) for k in ("delay_id", "transaction_id")} if found else "not there"))
        check(not problems, f"{kind}: a delayed event comes with its delay ID and no transaction ID ({len(problems)} of {ROUNDS} do not{f', first {problems[0]}' if problems else ''})")

    delayed("classic", lambda p: classic(p, a))
    delayed("sliding", lambda p: sliding(p, a, "delayed"))


if __name__ == "__main__":
    run_lab([], run)
