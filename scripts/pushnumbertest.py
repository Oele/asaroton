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
  * a message that is removed while it waits for the gateway is left out, and the number is put right
    after those that wait behind it;
  * an open invitation counts as well, from the push about it on, until it is accepted, declined or
    withdrawn, she is banned, or its room is deleted; from this server and from another. Not one
    that she would not be notified of (she ignores who sent it, or her invitation settings or push
    rules hold it back), and not a knock (#617);
  * a pusher that was told nothing gets nothing: one that is new, or that is switched off, that of an
    account that is locked, and each of them right after a restart.

Needs what scripts/fedlab.py needs. Takes about five minutes, as each of these waits for its pause.

Usage: scripts/pushnumbertest.py [--keep]
"""
import hashlib, hmac, json, threading, time, uuid
from http.server import BaseHTTPRequestHandler
from urllib.parse import quote as q

from fedlab import SHARED_SECRET, check, lab_http_server, run_lab, signed_event
from ownsendreadtest import request
from pendingleavetest import Resident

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


def scenario(hs, port, peer):
    there = Resident(hs, peer)
    alice, phone = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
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

    def pushed(about, key="full", timeout=20):
        """The number of the first push for this event, or for this room."""
        with arrived:
            first = lambda: next((n for n in got if about in (n.get("event_id"), n.get("room_id")) and n["devices"][0]["pushkey"] == key), None)
            arrived.wait_for(first, timeout)
            return (first() or {"counts": {}})["counts"].get("unread")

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
    since = len(got)
    hold.set()
    first = send(rooms[4])
    time.sleep(0.5)
    removed, last = send(rooms[6]), send(rooms[7])
    time.sleep(0.5)
    request(hs, "PUT", f"{API}/rooms/{q(rooms[6])}/redact/{q(removed)}/{uuid.uuid4().hex}", {}, b)
    seen = after(since, 2 * 7 + PAUSE)
    hold.clear()
    check(seen == ([("event", 1), ("event", 3), ("number", 2)],) * 2 and pushed(removed, timeout=0) is None,
          f"a message that is removed while it waits is left out, and the number is put right ({seen})")
    since = len(got)
    read(rooms[4], first)
    read(rooms[7], last)
    seen = after(since)
    check(seen == ([("number", 0)],) * 2, f"the others are read ({seen})")

    print("-- invitations")

    def invite(token=b):
        room = request(hs, "POST", API + "/createRoom", {"preset": "private_chat"}, token)["room_id"]
        request(hs, "POST", f"{API}/rooms/{q(room)}/invite", {"user_id": alice}, token)
        return room

    def lowered(what, expected, act):
        since = len(got)
        act()
        seen = after(since)
        check(seen == ([("number", expected)],) * 2, f"{what}: {expected} ({seen})")

    def change(what, room, token=desktop, **body):
        request(hs, "POST", f"{API}/rooms/{q(room)}/{what}", body, token)

    invitations, brought = [], []
    for token in (b, b, b, b, c):
        invitations.append(invite(token))
        brought.append((pushed(invitations[-1]), pushed(invitations[-1], "ids")))
    accepted, declined, withdrawn, deleted, _ = invitations
    check(brought == [(n, n) for n in range(1, 6)], f"each counts in the push that tells of it, and in the next ({brought})")
    unread, number = message(rooms[5])
    joined = request(hs, "GET", API + "/sync?timeout=0", None, desktop)["rooms"]["join"].values()
    counts = sum(room["unread_notifications"]["notification_count"] for room in joined)
    check(number == (6, 6) and counts == 1, f"so they do in that of a message, and not in the counts of a sync ({number}, {counts})")
    lowered("one is accepted", 5, lambda: change("join", accepted))
    unread_there, number = message(accepted)
    check(number == (6, 6), f"what is unread in that room counts ({number})")
    lowered("one is declined", 5, lambda: change("leave", declined))
    lowered("one is withdrawn", 4, lambda: change("kick", withdrawn, b, user_id=alice))
    lowered("the room of one is deleted", 3, lambda: request(hs, "DELETE", f"/_synapse/admin/v1/rooms/{q(deleted)}", {"purge": True}, admin))

    data = f"{API}/user/{q(alice)}/account_data/"
    rule = API + "/pushrules/global/override/.m.rule.invite_for_me/enabled"
    for what, path, held, free in [
            ("her push rules do not notify of invitations", rule, {"enabled": False}, {"enabled": True}),
            ("she takes no invitations", data + "m.invite_permission_config", {"default_action": "block"}, {}),
            ("she takes none from who sent it", data + "org.matrix.msc4155.invite_permission_config", {"ignored_users": [carol]}, {}),
            ("she ignores who sent it", data + "m.ignored_user_list", {"ignored_users": {carol: {}}}, None)]:
        lowered(what, 2, lambda: request(hs, "PUT", path, held, desktop))
        if free is not None:
            request(hs, "PUT", path, free, desktop)
            unread, number = message(rooms[5])
            check(number == (3, 3), f"and no longer, it counts again ({number})")
    ignored = invite(c)
    knocked = request(hs, "POST", API + "/createRoom", {"preset": "private_chat", "initial_state": [
        {"type": "m.room.join_rules", "state_key": "", "content": {"join_rule": "knock"}}]}, b)["room_id"]
    request(hs, "POST", f"{API}/knock/{q(knocked)}", {}, desktop)
    unread, number = message(rooms[5])
    check(number == (2, 2) and pushed(ignored, timeout=0) is None, f"neither another of hers counts, nor a knock ({number})")

    far = [f"!{name}:{peer.name}" for name in ("declined", "withdrawn", "banned")]
    sent, brought = [], []
    for room in far:
        sent.append(there.invite(room, "mod", alice))
        brought.append((pushed(room), pushed(room, "ids")))
    check(brought == [(3, 3), (4, 4), (5, 5)], f"those from another server count ({brought})")
    lowered("one of them is declined", 4, lambda: change("leave", far[0]))
    lowered("one is withdrawn there", 3, lambda: there.push(far[1], "mod", alice, "leave", [sent[1]]))
    since = len(got)
    there.push(far[2], "second", alice, "leave", [sent[2]])
    seen = after(since)
    unread, number = message(rooms[5])
    check(seen == ([], []) and number == (3, 3), f"one that another than its sender takes back stays, and counts ({seen}, {number})")
    lowered("she is banned there", 2, lambda: there.push(far[2], "second", alice, "ban", [sent[2]]))

    def invited_there():
        """A room of this server with somebody from the other, and their invitation of Alice: not sent yet."""
        room = request(hs, "POST", API + "/createRoom", {"preset": "public_chat", "room_version": "11",
                                                         "power_level_content_override": {"invite": 0}}, b)["room_id"]
        mod = peer.join(hs.fed, room, "mod")
        state = {(e["type"], e["state_key"]): e["event_id"] for e in request(hs, "GET", f"{API}/rooms/{q(room)}/state", None, b)}
        joined = state["m.room.member", mod]
        return room, *signed_event(peer.name, peer.key, "ed25519:k1", {
            "type": "m.room.member", "room_id": room, "sender": mod, "state_key": alice, "content": {"membership": "invite"},
            "auth_events": [state["m.room.create", ""], state["m.room.power_levels", ""], state["m.room.join_rules", ""], joined],
            "prev_events": [joined], "depth": 30, "origin_server_ts": int(time.time() * 1000)})

    def as_room_event(event_id, event):
        st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v1/send/{uuid.uuid4().hex}",
                         {"origin": peer.name, "origin_server_ts": int(time.time() * 1000), "pdus": [event]})
        assert st == 200 and r["pdus"] == {event_id: {}}, (st, r)

    # This server is in these rooms. An invitation comes over /invite, and as an event of the room.
    # When only the latter comes, nothing has looked at her invitation settings before the push.
    shared, event_id, event = invited_there()
    filtered = data + "org.matrix.msc4155.invite_permission_config"
    request(hs, "PUT", filtered, {"ignored_servers": [peer.name]}, desktop)
    as_room_event(event_id, event)
    unread, number = message(rooms[5])
    check(number == (2, 2) and pushed(shared, timeout=0) is None,
          f"one that comes as an event, from a server that she takes none from, brings no push and does not count ({number}, {pushed(shared, timeout=0)})")
    request(hs, "PUT", filtered, {}, desktop)
    unread, number = message(rooms[5])
    check(number == (3, 3), f"when she takes them, it counts ({number})")
    lowered("it is declined", 2, lambda: change("leave", shared))
    shared, event_id, event = invited_there()
    st, r = peer.fed(hs.fed, "PUT", f"/_matrix/federation/v2/invite/{q(shared)}/{q(event_id)}", {"room_version": "11", "event": event, "invite_room_state": []})
    assert st == 200, (st, r)
    brought = pushed(shared), pushed(shared, "ids")
    check(brought == (3, 3), f"one to a room that this server is in counts at once ({brought})")
    as_room_event(event_id, event)
    unread, number = message(rooms[5])
    check(number == (3, 3), f"and once, when it is an event of the room as well ({number})")
    lowered("all is read", 1, lambda: (read(rooms[5], unread), read(accepted, unread_there)))
    lowered("and that one is declined", 0, lambda: change("leave", shared))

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
    number = pushed(invite())
    check(number == 2, f"an invitation adds one ({number})")


if __name__ == "__main__":
    with lab_http_server(Gateway) as gateway:
        threading.Thread(target=gateway.serve_forever, daemon=True).start()
        try:
            run_lab(["there"], lambda hs, peers: scenario(hs, gateway.server_port, peers["there"]),
                    federation_extra='allowed_internal_ranges = ["127.0.0.1/32"]\n')
        finally:
            gateway.shutdown()
