#!/usr/bin/env python3
"""History is asked of other servers a little at a time, also when nobody waits for it any more.

A client that pages back past what Asaroton holds, or asks for the event nearest to a moment, has
it ask the room's other servers. That goes on when the client hangs up, since what comes is stored.
The lab: two Asaroton servers, hs1 and hs2, and a mock server `slow` that takes two seconds over
each answer. Alice on hs2 creates a room and writes 30 messages; three users of `slow` join; Bob on
hs1 joins last.

  * Bob pages back twelve times at once and hangs up each time: `slow` gets one question at a time,
    and once the history is there it is not asked for again;
  * Bob then pages back and gets all 30 messages;
  * Bob asks twelve times for the event nearest to a moment and hangs up: `slow` gets four questions
    at once;
  * an answer of 4 MB to that question is not read, and the other server's counts;
  * in a second room `slow` gives the history without one message, so that the one after it has to
    wait for the state there: a page that is read meanwhile does not skip what is still being
    stored.

Needs what scripts/fedlab.py needs. Takes about half a minute.

Usage: scripts/historylimittest.py [--keep]     (--keep leaves the work directories and databases)
"""
import re, socket, threading, time, urllib.parse

import fedlab
from fedlab import Peer, check

q = urllib.parse.quote


def main():
    fedlab.run_pair(run, configure=configure)


def configure(hs1, hs2):
    slow = Peer("slow")
    slow.destination = hs2.name
    hs1.peers.append(slow)
    hs2.peers.append(slow)


class Slow:
    """Answers after two seconds, and knows how many wait at once."""

    def __init__(self, answer):
        self.answer, self.lock, self.now, self.most, self.asked = answer, threading.Lock(), 0, 0, 0

    def __call__(self, handler, m):
        with self.lock:
            self.now += 1
            self.asked += 1
            self.most = max(self.most, self.now)
        time.sleep(2)
        # Counted out first: who reads the answer may ask the next question at once.
        with self.lock:
            self.now -= 1
        handler.answer(*self.answer)

    def quiet(self, seconds=60):
        """Waits until no question has been open for a second."""
        until, since = time.monotonic() + seconds, time.monotonic()
        while time.monotonic() - since < 1 and time.monotonic() < until:
            if self.now:
                since = time.monotonic()
            time.sleep(0.05)


def run(hs1, hs2):
    slow = hs2.peers[-1]
    _, a = hs2.register("alice")
    _, b = hs1.register("bob")

    def make_room():
        """A room with 30 messages, of which hs1 has the last. Returns its ID and theirs."""
        st, r = hs2.req("POST", "/_matrix/client/v3/createRoom", {"preset": "public_chat", "room_version": "11"}, a)
        assert st == 200, r
        room, sent = r["room_id"], []

        def send(n):
            st, r = hs2.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m{n}", {"msgtype": "m.text", "body": f"alice {n}"}, a)
            assert st == 200, r
            sent.append(r["event_id"])

        for n in range(1, 30):
            send(n)
        for n in range(3):
            slow.join(hs2.fed, room, f"s{n}")
        send(30)
        st, r = hs1.req("POST", f"/_matrix/client/v3/join/{q(room)}?server_name={q(hs2.name)}", {}, b)
        assert st == 200, r
        return room, sent

    room, sent = make_room()
    nothing = {"errcode": "M_NOT_FOUND", "error": "mock"}
    history, moment = Slow((404, nothing)), Slow((404, nothing))
    slow.routes.append((re.compile(r"/_matrix/federation/v1/backfill/([^/?]+)"), history))
    slow.routes.append((re.compile(r"/_matrix/federation/v1/timestamp_to_event/([^/?]+)"), moment))

    def and_hang_up(path, times=12):
        for _ in range(times):
            with socket.create_connection(("127.0.0.1", hs1.client_port), timeout=30) as sock:
                sock.sendall(f"GET {path} HTTP/1.1\r\nHost: hs\r\nAuthorization: Bearer {b}\r\n\r\n".encode())
                time.sleep(0.1)

    messages = f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=100"
    and_hang_up(messages)
    history.quiet()
    check(history.most == 1 and history.asked <= 3,
          f"paging back twelve times at once asks for the history once ({history.most} at once, {history.asked} in all)")
    asked = history.asked
    st, r = hs1.req("GET", messages, None, b)
    seen = {e["event_id"] for e in r.get("chunk", [])}
    check(st == 200 and seen >= set(sent), f"and it is there ({st}, {len(seen & set(sent))} of 30 messages, asked {history.asked - asked} more times)")

    near = f"/_matrix/client/v1/rooms/{q(room)}/timestamp_to_event?dir=f&ts="
    and_hang_up(near + "1000")
    moment.quiet()
    check(moment.most == 4, f"twelve questions for a moment ask four at once ({moment.most} at once, {moment.asked} in all)")
    moment.answer = (200, {"event_id": sent[0], "origin_server_ts": 1001, "padding": "x" * 4_000_000})
    st, r = hs1.req("GET", near + "1000", None, b)
    check(st == 200 and r.get("origin_server_ts") != 1001, f"an answer of 4 MB is not read ({st}, {r})")

    # As hs2 answers, but the history lacks a message and the state comes slowly.
    room, sent = make_room()

    def as_hs2(handler, m):
        st, r = slow.fed(hs2.fed, "GET", handler.path)
        if "/backfill/" in handler.path:
            r["pdus"] = [e for e in r["pdus"] if e["content"].get("body") != "alice 15"]
        elif "/state_ids/" in handler.path:
            state_asked.set()
            time.sleep(3)
        handler.answer(st, r)

    state_asked = threading.Event()
    slow.routes.insert(0, (re.compile(r"/_matrix/federation/v[12]/(backfill|state_ids|event|event_auth)/([^/?]+)"), as_hs2))
    messages = f"/_matrix/client/v3/rooms/{q(room)}/messages?dir=b&limit=100"
    first = threading.Thread(target=hs1.req, args=("GET", messages, None, b))
    first.start()
    check(state_asked.wait(20), "half-way the history the state is asked for")
    time.sleep(1)

    def lost(seen, token):
        """The numbers of the messages that `seen` and the pages from `token` on do not have."""
        for _ in range(8):
            st, r = hs1.req("GET", messages + (f"&from={q(token)}" if token else ""), None, b)
            assert st == 200, r
            seen += [e["event_id"] for e in r["chunk"]]
            token = r.get("end")
            if not token:
                break
        return [n for n, e in enumerate(sent, 1) if e not in seen and n != 15]

    st, r = hs1.req("GET", f"/_matrix/client/v3/rooms/{q(room)}/event/{q(sent[13])}", None, b)
    check(st == 200, f"the one before the gap is here already ({st})")
    st, r = hs1.req("GET", "/_matrix/client/v3/sync?timeout=0", None, b)
    assert st == 200, r
    view = r["rooms"]["join"][room]["timeline"]
    around = []
    context = f"/_matrix/client/v3/rooms/{q(room)}/context/{q(sent[13])}?limit=4"
    second = threading.Thread(target=lambda: around.append(hs1.req("GET", context, None, b)))
    second.start()
    missed = lost([], None)
    check(not missed, f"who pages back meanwhile misses none of the others ({missed})")
    first.join()
    second.join()
    st, r = around[0]
    after = [sent.index(e["event_id"]) + 1 for e in r.get("events_after", []) if e["event_id"] in sent]
    check(st == 200 and after == [16, 17], f"what follows an event half-way is what comes next ({st}, {after})")
    missed = lost([e["event_id"] for e in view["events"]], view.get("prev_batch"))
    check(not missed, f"nor does who had a first sync then and pages back from it ({missed})")


if __name__ == "__main__":
    main()
