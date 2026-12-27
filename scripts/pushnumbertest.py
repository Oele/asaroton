#!/usr/bin/env python3
"""The number on the app's icon goes down when its user reads on another device.

A push brings the number of what is unread. Without a new message nothing told the phone that it was
read on the desktop, and the number stayed. On a throwaway server, with a gateway that writes down
what it gets for Alice's pushers (one that wants all of an event, one that wants its ID only):

  * the number is that of the rooms with something unread, not of the messages; with
    `[push] badge = "messages"` it is that of the messages;
  * after she reads a message elsewhere each pusher gets one notification with the number alone: no
    event, no room, `prio: low`, and its own data;
  * ten rooms that are read in a row give one;
  * a message that comes meanwhile brings the right number, and nothing comes after it;
  * an answer of her own, a message that is removed and a room that she leaves lower it too;
  * it comes after the message that it is about, also when the gateway takes its time over that;
  * a pusher that was told nothing gets nothing: one that is new, or that is switched off, that of an
    account that is locked, and each of them right after a restart.

Needs what scripts/fedlab.py needs. Takes about two minutes, as each of these waits for its pause.

Usage: scripts/pushnumbertest.py [--keep]
"""
import hashlib, hmac, json, threading, time, uuid
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote as q

from fedlab import SHARED_SECRET, check, lab_http_server, run_lab
from ownsendreadtest import request

API = "/_matrix/client/v3"
# The pause is five seconds, and is looked at twice a second.
PAUSE = 8
got, arrived = [], threading.Condition()
hold = threading.Event()


class Gateway(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        notice = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["notification"]
        if hold.is_set() and "event_id" in notice:
            time.sleep(7)
        with arrived:
            got.append(notice)
            arrived.notify_all()
        body = b'{"rejected":[]}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def for_pusher(key, since=0):
    with arrived:
        return [n for n in got[since:] if n["devices"][0]["pushkey"] == key]


def numbers(key, since=0):
    """Per notification of this pusher: whether it is about an event, and its number."""
    return [("event" if "event_id" in n else "number", n["counts"].get("unread")) for n in for_pusher(key, since)]


def scenario(hs, port):
    alice, phone = hs.register("alice")
    bob, b = hs.register("bob")
    desktop = request(hs, "POST", API + "/login", {"type": "m.login.password", "identifier": {"type": "m.id.user", "user": "alice"},
                                                   "password": "pwpwpwpw"})["access_token"]
    nonce = request(hs, "GET", "/_synapse/admin/v1/register")["nonce"]
    mac = hmac.new(SHARED_SECRET.encode(), b"\0".join([nonce.encode(), b"root", b"pwpwpwpw", b"admin"]), hashlib.sha1).hexdigest()
    admin = request(hs, "POST", "/_synapse/admin/v1/register",
                    {"nonce": nonce, "username": "root", "password": "pwpwpwpw", "admin": True, "mac": mac})["access_token"]

    def set_pusher(key, token=phone, **data):
        request(hs, "POST", API + "/pushers/set", {
            "app_id": "test.number", "pushkey": key, "kind": "http", "app_display_name": "Test", "device_display_name": key, "lang": "en",
            "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify", "mark": key, **data},
        }, token)

    set_pusher("full")
    set_pusher("ids", format="event_id_only")

    def new_room():
        room = request(hs, "POST", API + "/createRoom", {"preset": "public_chat"}, b)["room_id"]
        request(hs, "POST", f"{API}/join/{q(room)}", {}, phone)
        return room

    rooms = [new_room() for _ in range(10)]

    def send(room, body="something", token=b):
        event = request(hs, "PUT", f"{API}/rooms/{q(room)}/send/m.room.message/{uuid.uuid4().hex}", {"msgtype": "m.text", "body": body}, token)["event_id"]
        return event

    def pushed(event, key="full", timeout=20):
        with arrived:
            there = lambda: next((n for n in got if n.get("event_id") == event and n["devices"][0]["pushkey"] == key), None)
            arrived.wait_for(there, timeout)
            return (there() or {"counts": {}})["counts"].get("unread")

    def message(room):
        """A message of which both pushers have been told, with the number that it brought."""
        event = send(room)
        return event, (pushed(event), pushed(event, "ids"))

    def read(room, event, kind="m.read"):
        request(hs, "POST", f"{API}/rooms/{q(room)}/receipt/{kind}/{q(event)}", {}, desktop)

    def after(since, seconds=PAUSE):
        time.sleep(seconds)
        return numbers("full", since), numbers("ids", since)

    print("-- one message")
    event, number = message(rooms[0])
    check(number == (1, 1), f"a message in one room brings the number 1 ({number})")
    since = len(got)
    read(rooms[0], event)
    time.sleep(2)
    check(len(got) == since, "nothing is sent at once")
    seen = after(since)
    check(seen == ([("number", 0)],) * 2, f"read elsewhere, each pusher is told 0, once ({seen})")
    alone = lambda key, data: {"counts": {"unread": 0}, "prio": "low", "devices": [
        {"app_id": "test.number", "pushkey": key, "pushkey_ts": 0, "data": {"mark": key, **data}, "tweaks": {}}]}
    notices = [for_pusher(key, since)[-1:] for key in ("full", "ids")]
    check(notices == [[alone("full", {})], [alone("ids", {"format": "event_id_only"})]],
          f"with the number alone, and what the pusher has set ({notices})")
    since = len(got)
    read(rooms[0], event)
    seen = after(since)
    check(seen == ([], []), f"the same receipt again tells nothing ({seen})")

    print("-- ten rooms")
    message(rooms[0])
    newest = [message(room) for room in rooms]
    check(newest[-1][1] == (10, 10), f"eleven messages in ten rooms are the number 10 ({[n for _, n in newest]})")
    since = len(got)
    for n, (room, (event, _)) in enumerate(zip(rooms, newest)):
        read(room, event, "m.read.private" if n % 2 else "m.read")
        time.sleep(0.4)
    seen = after(since)
    check(seen == ([("number", 0)],) * 2, f"ten rooms that are read in a row give one notification ({seen})")

    print("-- a message during the pause")
    event, _ = message(rooms[0])
    since = len(got)
    read(rooms[0], event)
    time.sleep(2)
    event, number = message(rooms[1])
    seen = after(since)
    check(number == (1, 1) and seen == ([("event", 1)],) * 2, f"it brings the number, and nothing comes after it ({number}, {seen})")

    print("-- what else lowers it")
    since = len(got)
    send(rooms[1], "an answer", desktop)
    seen = after(since)
    check(seen == ([("number", 0)],) * 2, f"an answer from another device ({seen})")
    event, _ = message(rooms[2])
    since = len(got)
    request(hs, "PUT", f"{API}/rooms/{q(rooms[2])}/redact/{q(event)}/{uuid.uuid4().hex}", {}, b)
    seen = after(since)
    check(seen == ([("number", 0)],) * 2, f"a message that is removed ({seen})")
    message(rooms[3])
    since = len(got)
    request(hs, "POST", f"{API}/rooms/{q(rooms[3])}/leave", {}, desktop)
    seen = after(since)
    check(seen == ([("number", 0)],) * 2, f"a room that she leaves ({seen})")

    print("-- a gateway that takes its time")
    since = len(got)
    hold.set()
    event = send(rooms[4])
    time.sleep(0.5)
    read(rooms[4], event)
    seen = after(since, 7 + PAUSE)
    hold.clear()
    check(seen == ([("event", 1), ("number", 0)],) * 2, f"the number comes after the message ({seen})")

    print("-- who is told nothing")
    event, _ = message(rooms[5])
    set_pusher("new")
    since = len(got)
    read(rooms[5], event)
    after(since)
    check(numbers("new") == [] and numbers("full", since) == [("number", 0)], f"a pusher that never got a push gets none of these ({numbers('new')})")

    ok = hs.req("PUT", f"/_synapse/admin/v1/experimental_features/{q(alice)}", {"features": {"msc3881": True}}, admin)
    assert ok[0] == 200, ok
    event, _ = message(rooms[5])
    since = len(got)
    off = {"app_id": "test.number", "pushkey": "ids", "kind": "http", "app_display_name": "Test", "device_display_name": "ids", "lang": "en",
           "org.matrix.msc3881.enabled": False, "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"}}
    request(hs, "POST", API + "/pushers/set", off, phone)
    read(rooms[5], event)
    seen = after(since)
    check(seen == ([("number", 0)], []), f"one that is switched off is not told ({seen})")

    lock = lambda locked: request(hs, "PUT", f"/_matrix/client/v1/admin/lock/{q(alice)}", {"locked": locked}, admin)
    event = send(rooms[6])
    check(pushed(event) == 1, "a message before the account is locked")
    lock(True)
    since = len(got)
    request(hs, "PUT", f"{API}/rooms/{q(rooms[6])}/redact/{q(event)}/{uuid.uuid4().hex}", {}, b)
    seen = after(since)
    check(seen == ([], []), f"nor is one of a locked account ({seen})")
    lock(False)

    print("-- after a restart, counting messages")
    event = send(rooms[7])
    check(pushed(event) == 1, "a message before the restart")
    hs.stop()
    hs.extra_config += '\n[push]\nbadge = "messages"\n'
    hs.start()
    since = len(got)
    read(rooms[7], event)
    seen = after(since)
    check(seen == ([], []), f"this server has told nobody a number yet, and tells none ({seen})")
    events = [send(room) for room in (rooms[7], rooms[7], rooms[8])]
    number = pushed(events[-1])
    since = len(got)
    read(rooms[7], events[1])
    seen = after(since)
    check(number == 3 and seen[0] == [("number", 1)], f"three messages in two rooms are the number 3, and 1 when the first room was read ({number}, {seen})")


if __name__ == "__main__":
    with lab_http_server(Gateway) as gateway:
        threading.Thread(target=gateway.serve_forever, daemon=True).start()
        try:
            run_lab([], lambda hs, _: scenario(hs, gateway.server_port),
                    federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.1/32"]\n')
        finally:
            gateway.shutdown()
