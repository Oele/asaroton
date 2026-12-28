#!/usr/bin/env python3
"""Messages missed during an outage come in their place, not a few of them (tracker #494).

A server that sends only the newest event of a room once the other is back, leaves it to that
one to ask for what came before. `/get_missing_events` gives some twenty events at a time, so
the server under test asks again until nothing is missing, within bounds:

  * two Asaroton servers, one of them down while 35 messages are written, whose queue is
    emptied: they all come through sync, oldest first, before the message that led to them, and
    count as unread, but a phone hears of no more than the newest ten and that message;
  * someone joins a room while a message is written there that follows on older history: the
    room's old messages do not come as new ones;
  * a mock server with a gap larger than the bound of 500 events: sync says `limited`, the rest
    comes by paging back, and the next event of the same transaction does not start anew;
  * a server that answers with the same events every time is asked once more and no further;
  * two servers that both send an event above the same gap, in a room where the depth of events
    has been reset: it is fetched once, and its events come in order;
  * while a server takes its time to answer, a message sent here, or one that comes from another
    server, does not wait for it, neither for the missing events nor for the state at a gap.

Needs what scripts/fedlab.py needs. Takes about a minute.

Usage: scripts/outagegaptest.py [--keep]
"""
import json
import re
import threading
import time
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler

from fedlab import Peer, base, check, lab_http_server, run_pair, signed_event, wait_for

API = "/_matrix/client/v3"
FED = "/_matrix/federation"
BOUND = 500
# How long a transaction may take: hundreds of events are taken in one after the other, and the
# machine can be busy. What it took is in the output.
PATIENCE = 120
q = urllib.parse.quote
notified = []


class Gateway(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        text = body.get("notification", {}).get("content", {}).get("body")
        if text:
            notified.append(text)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


def ask(hs, token, method, path, body=None):
    st, r = hs.req(method, path, body, token)
    assert st == 200, (method, path, st, r)
    return r


def texts(events):
    return [e["content"].get("body", e["type"]) for e in events]


def sync(hs, token, room, since=None, limit=1000):
    """The room's timeline and unread count in `/sync`, and the token for the next."""
    given = q(json.dumps({"room": {"timeline": {"limit": limit}}}))
    r = ask(hs, token, "GET", f"{API}/sync?timeout=0&filter={given}" + (f"&since={since}" if since else ""))
    joined = r["rooms"].get("join", {}).get(room, {})
    return joined.get("timeline", {"events": [], "limited": False}), joined.get("unread_notifications", {}), r["next_batch"]


def newest(hs, token, room):
    return ask(hs, token, "GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=1")["chunk"][0]


def create(hs, token):
    return ask(hs, token, "POST", f"{API}/createRoom", {"preset": "public_chat", "room_version": "11"})["room_id"]


def say(hs, token, room, body):
    return ask(hs, token, "PUT", f"{API}/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}",
               {"msgtype": "m.text", "body": body})["event_id"]


class History:
    """What a mock server knows of a room: events of its user, the state, and how it answers.

    It walks back from what is asked as the spec has it, at most twenty events an answer."""

    def __init__(self, peer):
        self.peer = peer
        self.events = {}
        self.state = []
        self.delay = self.state_delay = 0
        self.stuck = False
        self.asked, self.states_asked, self.given = [], [], 0
        peer.put_routes.append((re.compile(rf"{FED}/v1/get_missing_events/"), self.serve_missing))
        peer.routes.append((re.compile(rf"{FED}/v1/state_ids/"), self.serve_state_ids))
        peer.routes.append((re.compile(rf"{FED}/v1/event/([^/?]+)"), self.serve_event))
        peer.routes.append((re.compile(rf"{FED}/v1/backfill/[^?]+\?(.*)"), self.serve_backfill))

    def walk(self, latest, stop, limit):
        found, edge = [], list(latest)
        while edge and len(found) < limit:
            edge = [p for i in edge for p in self.events.get(i, {}).get("prev_events", []) if p in self.events and p not in stop and p not in found]
            edge = list(dict.fromkeys(edge))
            found += edge
        return [self.events[i] for i in found[:limit]]

    def serve_missing(self, handler, m, body):
        self.asked.append(body)
        time.sleep(self.delay)
        latest = self.asked[0]["latest_events"] if self.stuck else body["latest_events"]
        events = self.walk(latest, body["earliest_events"], min(body.setdefault("limit", 10), 20))
        self.given += len(events)
        handler.answer(200, {"events": events[::-1]})

    def serve_state_ids(self, handler, m):
        self.states_asked.append(handler.path)
        time.sleep(self.state_delay)
        handler.answer(200, {"pdu_ids": self.state, "auth_chain_ids": self.state})

    def serve_event(self, handler, m):
        event = self.events.get(urllib.parse.unquote(m.group(1)))
        handler.answer(*((200, {"origin": self.peer.name, "origin_server_ts": 0, "pdus": [event]}) if event else (404, {"errcode": "M_NOT_FOUND", "error": "mock"})))

    def serve_backfill(self, handler, m):
        asked = urllib.parse.parse_qs(m.group(1))
        events = [self.events[i] for i in asked["v"] if i in self.events]
        events += self.walk(asked["v"], (), int(asked["limit"][0]) - len(events))
        handler.answer(200, {"origin": self.peer.name, "origin_server_ts": 0, "pdus": events})

    def enter(self, hs, token, room, localpart):
        """Join a room."""
        self.room, self.user = room, self.peer.join(hs.fed, room, localpart)
        self.asked, self.states_asked, self.given = [], [], 0
        self.look(hs, token)

    def look(self, hs, token):
        """Take the state of the room as it is now for that at every event of this server."""
        self.known = {(e["type"], e["state_key"]): e for e in ask(hs, token, "GET", f"{API}/rooms/{q(self.room)}/state")}
        self.state = [e["event_id"] for e in self.known.values()]

    def write(self, body, prevs, depth):
        event_id, event = signed_event(self.peer.name, self.peer.key, "ed25519:k1", {
            "type": "m.room.message", "room_id": self.room, "sender": self.user, "content": {"msgtype": "m.text", "body": body},
            "auth_events": [self.known[k]["event_id"] for k in (("m.room.create", ""), ("m.room.power_levels", ""), ("m.room.member", self.user))],
            "prev_events": prevs, "depth": depth, "origin_server_ts": int(time.time() * 1000)})
        self.events[event_id] = event
        return event_id

    def chain(self, name, count, after, depth, step=1):
        """`count` messages after one another; their IDs."""
        ids = []
        for n in range(1, count + 1):
            after = self.write(f"{name}{n}", [after], depth + n * step)
            ids.append(after)
        return ids

    def push(self, hs, *ids):
        st, r = self.peer.fed(hs.fed, "PUT", f"{FED}/v1/send/{uuid.uuid4().hex}",
                              {"origin": self.peer.name, "origin_server_ts": 0, "pdus": [self.events[i] for i in ids], "edus": []}, PATIENCE)
        assert st == 200, (st, r)
        return [r["pdus"].get(i) for i in ids]


def outage(hs1, hs2):
    print("-- a server was down while 35 messages were written")
    alice, a = hs2.register("alice")
    bob, b = hs1.register("bob")
    room = create(hs2, a)
    ask(hs1, b, "POST", f"{API}/join/{q(room)}?server_name={q(hs2.name)}", {})
    ask(hs1, b, "POST", f"{API}/pushers/set", {
        "app_id": "test.outage", "pushkey": "key-of-bob", "kind": "http", "app_display_name": "Test",
        "device_display_name": "Device", "lang": "en",
        "data": {"url": f"http://127.0.0.1:{GATEWAY.server_address[1]}/_matrix/push/v1/notify"}})
    for n in range(1, 6):
        say(hs2, a, room, f"m{n}")
    assert wait_for(lambda: newest(hs1, b, room)["content"].get("body") == "m5", 30)
    ask(hs1, b, "POST", f"{API}/rooms/{q(room)}/receipt/m.read/{q(newest(hs1, b, room)['event_id'])}", {})
    _, _, since = sync(hs1, b, room)
    wait_for(lambda: "m5" in notified, 10)
    notified.clear()

    hs1.stop()
    for n in range(6, 41):
        say(hs2, a, room, f"m{n}")
    # Asaroton keeps what it could not send; other servers send the newest event only. Without
    # its queue this one does the same.
    hs2.stop()
    hs2.query(f"DELETE FROM {base('federation_outbox', hs2)}")
    hs2.start()
    hs1.start()
    say(hs2, a, room, "m41")
    # A request from the other side ends the wait between attempts.
    hs1.req("GET", f"{API}/profile/{q(alice)}", None, b)
    wait_for(lambda: newest(hs1, b, room)["content"].get("body") == "m41", 90, 0.3)

    timeline, unread, _ = sync(hs1, b, room, since)
    got = texts(timeline["events"])
    check(got == [f"m{n}" for n in range(6, 42)], f"sync gives the 35 missed messages in order, then the new one ({got[:2]} .. {got[-2:]}, {len(got)})")
    check(not timeline.get("limited"), "and says nothing is left out")
    check(unread.get("notification_count") == 36, f"they count as unread ({unread})")
    seen, token = [], None
    for _ in range(12):
        r = ask(hs1, b, "GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=10" + (f"&from={q(token)}" if token else ""))
        seen += texts(r["chunk"])
        token = r.get("end")
        if not token:
            break
    check([t for t in seen if re.fullmatch(r"m\d+", t)] == [f"m{n}" for n in range(41, 0, -1)], "paging back gives every message once, newest first")
    wait_for(lambda: "m41" in notified, 10)
    time.sleep(1)
    check(sorted(notified, key=lambda t: int(t[1:])) == [f"m{n}" for n in range(31, 42)], f"a device hears of the newest ten and the new one ({notified})")


def join_history(hs1, hs2, far):
    print("-- a message written while someone joins")
    _, a = hs2.register("ada")
    _, b = hs1.register("ben")
    room = create(hs2, a)
    far.peer.destination = hs2.name
    far.enter(hs2, a, room, "fay")
    far.peer.destination = hs1.name
    old = far.chain("old", 30, far.known[("m.room.member", far.user)]["event_id"], 6)
    for n in range(30):
        say(hs2, a, room, f"talk{n}")
    ask(hs1, b, "POST", f"{API}/join/{q(room)}?server_name={q(hs2.name)}", {})
    _, _, since = sync(hs1, b, room)
    joined = newest(hs1, b, room)["event_id"]
    st, event = far.peer.fed(hs1.fed, "GET", f"{FED}/v1/event/{q(joined)}")
    depth = event["pdus"][0]["depth"]
    side = far.write("meanwhile", [old[-1]], depth)
    answer = far.push(hs1, far.write("after", [joined, side], depth + 1))
    check(answer == [{}], f"the event after both is taken ({answer})")
    timeline, _, _ = sync(hs1, b, room, since)
    got = texts(timeline["events"])
    check(got == ["meanwhile", "after"], f"no history from before the join comes as new ({got})")


def bounds(hs, far, near):
    alice, a = hs.register("alex")

    def fresh():
        """A room with both mock servers in it, and the event that its missed ones follow."""
        room = create(hs, a)
        near.enter(hs, a, room, "nora")
        far.enter(hs, a, room, "finn")
        near.look(hs, a)
        last = newest(hs, a, room)["event_id"]
        return room, last, sync(hs, a, room)[2]

    print(f"-- a gap of 700 messages, with a bound of {BOUND}")
    room, last, since = fresh()
    ids = far.chain("m", 700, last, 20)
    others = far.chain("x", 100, last, 1000)
    started = time.monotonic()
    answers = far.push(hs, ids[-1], others[-1])
    took = time.monotonic() - started
    check(answers[0] == {} and took < PATIENCE, f"the event above the gap is taken after {took:.1f} s ({answers[0]})")
    check(BOUND <= far.given <= BOUND + 20, f"the server is asked for {BOUND} events for the whole transaction ({far.given} in {len(far.asked)} requests)")
    check(all(r["limit"] <= 20 for r in far.asked), "never more than 20 at a time")
    timeline, _, _ = sync(hs, a, room, since, 50)
    check(texts(timeline["events"]) == [f"m{n}" for n in range(651, 701)] and timeline["limited"], f"sync gives the newest and says `limited` ({len(timeline['events'])})")
    timeline, _, _ = sync(hs, a, room, since)
    got = texts(timeline["events"])
    check(got == [f"m{n}" for n in range(701 - len(got), 701)] and timeline["limited"], f"all that was fetched is in order, from {got[0]} on, with the gap told")
    rest, token = [], timeline["prev_batch"]
    for _ in range(20):
        r = ask(hs, a, "GET", f"{API}/rooms/{q(room)}/messages?dir=b&limit=50&from={q(token)}")
        rest += [t for t in texts(r["chunk"]) if re.fullmatch(r"m\d+", t)]
        token = r.get("end")
        if not token or len(rest) >= 700 - len(got):
            break
    check(rest == [f"m{n}" for n in range(700 - len(got), 0, -1)], f"paging back from there gives the rest ({len(rest)})")

    print("-- a server that gives the same events every time")
    room, last, since = fresh()
    ids = far.chain("s", 60, last, 20)
    far.stuck = True
    answers = far.push(hs, ids[-1])
    far.stuck = False
    check(answers == [{}] and len(far.asked) == 2, f"it is asked twice ({len(far.asked)} requests, {answers})")
    timeline, _, _ = sync(hs, a, room, since)
    check(texts(timeline["events"]) == [f"s{n}" for n in range(40, 61)] and timeline["limited"], "what it gave is there, with the gap told")

    print("-- two servers send an event above the same gap")
    room, last, since = fresh()
    # Their depth is of no use: that of the room's creation, for all of them.
    ids = far.chain("t", 60, last, 1, 0)
    near.events.update(far.events)
    tips = [far.write("far", [ids[-1]], 100), near.write("near", [ids[-1]], 100)]
    far.delay = near.delay = 0.3
    pushes = [threading.Thread(target=h.push, args=(hs, tip)) for h, tip in zip((far, near), tips)]
    for t in pushes:
        t.start()
    for t in pushes:
        t.join()
    far.delay = near.delay = 0
    asked = len(far.asked) + len(near.asked)
    check(asked <= 4, f"it is fetched once ({asked} requests)")
    timeline, _, _ = sync(hs, a, room, since)
    got = texts(timeline["events"])
    check(got[:-2] == [f"t{n}" for n in range(1, 61)] and set(got[-2:]) == {"far", "near"} and not timeline["limited"], f"everything comes once and in order ({len(got)})")

    for what in ("the missing events", "the state at a gap"):
        print(f"-- a server that is slow to give {what}")
        room, last, since = fresh()
        ids = far.chain("w", 60, last, 20)
        if what == "the missing events":
            far.delay = 4
        else:
            far.state_delay, far.stuck = 6, True
        started = time.monotonic()
        answers = []
        slow = threading.Thread(target=lambda: answers.extend(far.push(hs, ids[-1])))
        slow.start()
        assert wait_for(lambda: far.states_asked if far.stuck else far.asked, 10)
        time.sleep(0.5)
        here = time.monotonic()
        say(hs, a, room, "meanwhile here")
        here = time.monotonic() - here
        there = time.monotonic()
        near.push(hs, near.write("meanwhile there", [last], 21))
        there = time.monotonic() - there
        got = texts(sync(hs, a, room, since)[0]["events"])
        check(got == ["meanwhile here", "meanwhile there"], f"clients get both ({got})")
        waiting = slow.is_alive()
        slow.join()
        took = time.monotonic() - started
        far.delay = far.state_delay = 0
        far.stuck = False
        check(waiting and here < 2, f"a message sent here does not wait for it ({here:.1f} s)")
        check(waiting and there < 2, f"nor does one from another server ({there:.1f} s)")
        check(answers == [{}] and took < PATIENCE, f"the slow server's event is taken all the same ({took:.1f} s, {answers})")
        timeline, _, _ = sync(hs, a, room, since)
        got = texts(timeline["events"])
        check(got == [f"w{n}" for n in range(61 - len(got), 61)] and len(got) > 20 and timeline["limited"], f"and what it gave comes after them, with the gap told ({len(got)} events)")


def configure(hs1, hs2):
    hs1.federation_extra = 'allowed_internal_ranges = ["127.0.0.0/8"]'
    hs2.peers.append(FAR)


def run(hs1, hs2):
    far, near = History(FAR), History(NEAR)
    outage(hs1, hs2)
    join_history(hs1, hs2, far)
    NEAR.destination = hs1.name
    bounds(hs1, far, near)


if __name__ == "__main__":
    FAR, NEAR = Peer("far"), Peer("near")
    GATEWAY = lab_http_server(Gateway)
    threading.Thread(target=GATEWAY.serve_forever, daemon=True).start()
    run_pair(run, hs1_peers=[FAR, NEAR], configure=configure)
