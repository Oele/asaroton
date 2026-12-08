#!/usr/bin/env python3
"""The device that sent an event gets its transaction ID back, even from a sync woken at once.

A send stored the event and woke the waiting syncs before it saved the client's transaction ID.
A sync that woke fast enough served the sender's own event without `unsigned.transaction_id`, so
the client showed its local echo and the server's copy side by side (seen in a Smaltino web test
against the lab, once in three runs).

Ada's first device waits in a sync (classic `/sync`, then sliding sync) while the same device
sends a message; the sync must answer with the event and her transaction ID. Each kind runs
ROUNDS times, to give the race its chance. Then her second device must see the same events
without a transaction ID (it did not send them), and a redaction sent with a transaction ID
comes back with it too.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/txnechotest.py [--keep]
"""
import threading
import urllib.parse
import uuid

from fedlab import check, run_lab

SLIDING = "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync"
ROUNDS = 40
WAIT_MS = 10000


def run(hs, peers):
    ada, a = hs.register("ada")
    st, r = hs.req("POST", "/_matrix/client/v3/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "ada"}, "password": "pwpwpwpw"})
    assert st == 200, r
    a2 = r["access_token"]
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
        body = {"conn_id": conn, "lists": {"all": {"ranges": [[0, 5]], "timeline_limit": 5, "required_state": []}}}
        st, r = hs.req("POST", f"{SLIDING}?timeout={WAIT_MS}" + (f"&pos={pos}" if pos else ""), body, token)
        assert st == 200, r
        return r["pos"], r.get("rooms", {}).get(room, {}).get("timeline", [])

    def race(kind, poll):
        """Send while a sync of the sending device waits; count events that came back
        without (or with the wrong) transaction ID."""
        pos, _ = poll(None)
        wrong, seen = [], 0
        for i in range(ROUNDS):
            txn = f"{kind}-{i}-{uuid.uuid4().hex[:8]}"
            got = {}

            def wait(p=pos):
                got["r"] = poll(p)

            t = threading.Thread(target=wait)
            t.start()
            # The sync is in flight before the send; it may still be computing its first
            # answer, which then simply has nothing new.
            event_id = send(txn, f"{kind} {i}")
            t.join()
            pos, events = got["r"]
            mine = [e for e in events if e.get("event_id") == event_id]
            if not mine:
                # Woken by something else or answered before the send: catch up once.
                pos, events = poll(pos)
                mine = [e for e in events if e.get("event_id") == event_id]
            for e in mine:
                seen += 1
                if e.get("unsigned", {}).get("transaction_id") != txn:
                    wrong.append((i, e.get("unsigned", {}).get("transaction_id")))
        check(seen == ROUNDS and not wrong,
              f"{kind}: all {ROUNDS} own events came back with their transaction ID (seen {seen}, without or wrong: {wrong[:5]})")

    race("classic", lambda p: classic(p, a))
    race("sliding", lambda p: sliding(p, a, "echo"))

    # Ada's second device did not send them: no transaction ID there.
    _, events = sliding(None, a2, "other")
    own = [e for e in events if e.get("sender") == ada and e.get("type") == "m.room.message"]
    check(own and all("transaction_id" not in e.get("unsigned", {}) for e in own),
          f"the other device of the sender gets no transaction ID ({len(own)} events)")

    # A redaction sent with a transaction ID echoes it as well.
    pos, _ = sliding(None, a, "redact")
    target = send(f"target-{uuid.uuid4().hex[:8]}", "to be redacted")
    pos, _ = sliding(pos, a, "redact")
    txn = f"redact-{uuid.uuid4().hex[:8]}"
    got = {}
    t = threading.Thread(target=lambda: got.setdefault("r", sliding(pos, a, "redact")))
    t.start()
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q}/redact/{urllib.parse.quote(target)}/{txn}", {"reason": "test"}, a)
    assert st == 200, r
    t.join()
    pos, events = got["r"]
    red = [e for e in events if e.get("event_id") == r["event_id"]]
    if not red:
        pos, events = sliding(pos, a, "redact")
        red = [e for e in events if e.get("event_id") == r["event_id"]]
    check(red and red[0].get("unsigned", {}).get("transaction_id") == txn,
          f"a redaction comes back with its transaction ID ({red[0].get('unsigned') if red else 'not seen'})")


if __name__ == "__main__":
    run_lab([], run)
