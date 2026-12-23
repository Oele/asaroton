#!/usr/bin/env python3
"""Push rules are limited, and one bad rule does not stop pushes for everyone.

Every push rule of a user is evaluated for every event in the user's rooms, in the push worker
(one for the whole server) and for unread counts. A keyword rule builds a regular expression
each time: one of 256 bytes costs a few milliseconds against a long message, and one of some
ten thousand bytes makes ruma's regex builder give up with a panic, which ended the push
worker: no pushes for anybody until a restart. And there was no limit on the number or size of
rules (tracker #145, after Synapse's GHSA-x345 and GHSA-fp53). On a throwaway server, with a
push gateway that records what it is sent:

  * a keyword pattern of 257 bytes is refused, one of 256 taken;
  * a rule with 21 conditions is refused, as is an event_match pattern over 256 bytes;
  * 50 keyword rules are taken, the 51st is refused;
  * a keyword rule of 30,000 bytes stored before the limits (planted in the database) does not
    stop the push worker: carol's gateway gets the two messages bob sends after it, and alice,
    whose rule it is, can still sync.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/pushrulelimittest.py [--keep]     (--keep leaves the work directory and database)
"""
import json, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fedlab import BACKEND, check, free_port, query, run_lab, wait_for

q = urllib.parse.quote
lock = threading.Lock()
pushed = []  # (pushkey, event_id)


class Gateway(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        notification = body.get("notification", {})
        for device in notification.get("devices", []):
            with lock:
                pushed.append((device.get("pushkey"), notification.get("event_id")))
        data = json.dumps({"rejected": []}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


PORT = free_port()
threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", PORT), Gateway).serve_forever, daemon=True).start()


def main():
    run_lab(["mock"], run, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n')


def run(hs, peers):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    for token, key in ((a, "key-of-alice"), (c, "key-of-carol")):
        st, r = hs.req("POST", "/_matrix/client/v3/pushers/set", {
            "app_id": "test.limits", "pushkey": key, "kind": "http", "app_display_name": "Test",
            "device_display_name": "Device", "lang": "en",
            "data": {"url": f"http://127.0.0.1:{PORT}/_matrix/push/v1/notify"},
        }, token)
        assert st == 200, r

    def put(kind, rule_id, body):
        return hs.req("PUT", f"/_matrix/client/v3/pushrules/global/{kind}/{q(rule_id)}", body, a)

    st, r = put("content", "long", {"pattern": "x" * 257, "actions": ["notify"]})
    check(st == 400, f"a keyword pattern of 257 bytes is refused ({st} {r.get('error', '')})")
    st, r = put("content", "long", {"pattern": "x" * 256, "actions": ["notify"]})
    check(st == 200, f"one of 256 bytes is taken ({st} {r})")
    many = [{"kind": "event_match", "key": f"content.k{i}", "pattern": "v"} for i in range(21)]
    st, r = put("override", "many", {"conditions": many, "actions": ["notify"]})
    check(st == 400, f"a rule with 21 conditions is refused ({st} {r.get('error', '')})")
    st, r = put("override", "wide", {"conditions": [{"kind": "event_match", "key": "content.body", "pattern": "y" * 300}], "actions": ["notify"]})
    check(st == 400, f"an event_match pattern of 300 bytes is refused ({st} {r.get('error', '')})")
    statuses = [put("content", f"kw{i}", {"pattern": f"word{i}", "actions": ["notify"]})[0] for i in range(49)]
    check(set(statuses) == {200}, f"50 keyword rules are taken ({sorted(set(statuses))})")
    st, r = put("content", "kw-too-many", {"pattern": "one-more", "actions": ["notify"]})
    check(st == 400, f"the 51st is refused ({st} {r.get('error', '')})")

    # A rule from before the limits: one keyword rule's pattern made 30,000 bytes long.
    huge = "*" + "a*" * 15000 + "b"
    text, value = ("ruleset::text", "({})::jsonb") if BACKEND == "postgres" else ("ruleset", "{}")
    replaced = value.format(f"replace({text}, '\"word0\"', '\"{huge}\"')")
    query(f"UPDATE push_rules SET ruleset = {replaced} WHERE user_id = '{alice}'")
    hs.stop()
    hs.start()

    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "invite": [alice, carol], "name": "Three"}, b)
    assert st == 200, r
    room = r["room_id"]
    for token in (a, c):
        st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, token)
        assert st == 200, r

    def send(n):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m{n}", {"msgtype": "m.text", "body": f"message {n}"}, b)
        assert st == 200, r
        return r["event_id"]

    first = send(1)
    second = send(2)
    got = wait_for(lambda: {("key-of-carol", first), ("key-of-carol", second)} <= set(pushed), 10, 0.2)
    check(got, f"carol's gateway gets both messages sent after the bad rule ({[e for k, e in pushed if k == 'key-of-carol']})")
    st, r = hs.req("GET", "/_matrix/client/v3/sync?timeout=0", None, a)
    check(st == 200 and room in r.get("rooms", {}).get("join", {}), f"alice, whose rule it is, can still sync ({st})")
    check(hs.proc.poll() is None, "the server is still running")


if __name__ == "__main__":
    main()
