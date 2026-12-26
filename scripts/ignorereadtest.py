#!/usr/bin/env python3
"""Check unread counts and push badges when an ignore list changes.

Alice ignores Bob after seeing a mention and a thread reply. Both should
disappear from the timeline and counts immediately. Bob's topic change
stays visible, but only Carol's message counts until Alice removes Bob
from the list. Nobody sends a read receipt.

Usage: scripts/ignorereadtest.py [--keep]
"""
import json
import threading
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fedlab import check, on_lab_port, run_lab, wait_for
from ownsendreadtest import CLASSIC, SLIDING, THREADED, counts, request


def scenario(hs, peers):
    with_gateway(hs, exercise)


def with_gateway(hs, exercise):
    pushed = {}
    arrived = threading.Condition()

    class Gateway(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            if self.path != "/_matrix/push/v1/notify":
                self.send_error(404)
                return
            notice = json.loads(self.rfile.read(int(self.headers["Content-Length"])))["notification"]
            with arrived:
                # Without an event it is the number for the app's icon alone.
                if "event_id" in notice:
                    pushed.setdefault(notice["event_id"], notice)
                arrived.notify_all()
            reply = b'{"rejected":[]}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(reply)))
            self.end_headers()
            self.wfile.write(reply)

    with on_lab_port(lambda port: ThreadingHTTPServer(("127.0.0.1", port), Gateway)) as gateway:
        worker = threading.Thread(target=gateway.serve_forever, daemon=True)
        worker.start()
        try:
            exercise(hs, gateway.server_port, pushed, arrived)
        finally:
            gateway.shutdown()
            worker.join()


def wait_push(pushed, arrived, event):
    with arrived:
        if not arrived.wait_for(lambda: event in pushed, timeout=10):
            raise AssertionError(f"no push for {event} within 10 seconds")
        return pushed[event]


def exercise(hs, port, pushed, arrived):
    alice, a = hs.register("alice")
    bob, b = hs.register("bob")
    carol, c = hs.register("carol")
    api = "/_matrix/client/v3"
    room = request(hs, "POST", api + "/createRoom", {"preset": "public_chat"}, b)["room_id"]
    path = api + "/rooms/" + urllib.parse.quote(room, safe="")
    for token in (a, c):
        request(hs, "POST", path + "/join", {}, token)
    ignore = api + "/user/" + urllib.parse.quote(alice, safe="") + "/account_data/m.ignored_user_list"
    sent = set()

    def send(token, body, mention=False, thread=None):
        content = {"msgtype": "m.text", "body": body}
        if mention:
            content["m.mentions"] = {"user_ids": [alice]}
        if thread:
            content["m.relates_to"] = {"rel_type": "m.thread", "event_id": thread, "is_falling_back": True,
                                       "m.in_reply_to": {"event_id": thread}}
        url = f"{path}/send/m.room.message/{uuid.uuid4().hex}"
        event = request(hs, "PUT", url, content, token)["event_id"]
        if not isinstance(event, str) or not event or event in sent:
            raise AssertionError(f"invalid or repeated event ID for {body}")
        sent.add(event)
        return event

    def badge(event, sender, expected):
        notice = wait_push(pushed, arrived, event)
        devices = [(d["app_id"], d["pushkey"]) for d in notice["devices"]]
        actual = notice["counts"]["unread"]
        check(notice["room_id"] == room and notice["sender"] == sender and devices == [("test.ignore", "alice-key")]
              and type(actual) is int and actual == expected,
              f"push for {event} from {sender} to Alice: badge {actual}, expected {expected}")

    topic = {"topic": "New topic", "m.mentions": {"user_ids": [alice]}}

    def verify(stage, visible, main, threads, topic_id=None):
        total = tuple(sum(column) for column in zip(main, *threads.values()))
        for view in (THREADED, CLASSIC, SLIDING):
            if view == SLIDING:
                body = {"room_subscriptions": {room: {"required_state": [], "timeline_limit": 10}}}
                data = request(hs, "POST", view, body, a)["rooms"][room]
                timeline = data["timeline"]
            else:
                result = request(hs, "GET", view, token=a)
                data = result["rooms"]["join"][room]
                timeline = data["timeline"]["events"]
            messages = [e["event_id"] for e in timeline if e["type"] == "m.room.message"]
            if messages != visible:
                raise AssertionError(f"{stage} {view}: saw {messages}, expected {visible}")
            if topic_id is not None:
                topics = [e for e in timeline if e["type"] == "m.room.topic"]
                check(len(topics) == 1 and topics[0]["event_id"] == topic_id
                      and topics[0]["sender"] == bob and topics[0].get("state_key") == ""
                      and topics[0]["content"] == topic,
                      f"{stage} {view}: Bob's topic and mention remain visible as state")
            actual = counts(data["unread_notifications"])
            if view == THREADED:
                split = {k: counts(v) for k, v in data.get("unread_thread_notifications", {}).items()}
                check((actual, split) == (main, threads),
                      f"{stage}: main {actual}, threads {split}, expected {main} and {threads}")
            elif view == CLASSIC:
                since = result["next_batch"]
                check(actual == total and "unread_thread_notifications" not in data,
                      f"{stage}: classic total {actual}, expected {total}")
            else:
                top = counts(data)
                check(top == actual == total, f"{stage}: sliding totals {top} and {actual}, expected {total}")
        return since

    def change_list(since, users, expected):
        request(hs, "PUT", ignore, {"ignored_users": users}, a)
        url = CLASSIC + "&" + urllib.parse.urlencode({"since": since})
        result = request(hs, "GET", url, token=a)
        data = result.get("rooms", {}).get("join", {}).get(room)
        actual = counts(data["unread_notifications"]) if data else None
        check(actual == expected, f"incremental sync with ignored users {list(users)}: {actual}, expected {expected}")

    root = send(a, "root")
    first = send(b, "first mention", mention=True)
    reply = send(b, "reply", thread=root)

    # Warm the counts only once all sends have reached the reader's sync position.
    def caught_up():
        joined = request(hs, "GET", CLASSIC, token=a)["rooms"]["join"]
        return any(e["event_id"] == reply for e in joined[room]["timeline"]["events"])

    if not wait_for(caught_up, 10):
        raise AssertionError("initial sync never reached the thread reply")
    thread = {root: (1, 0)}
    before = [root, first, reply]
    since = verify("warm cache", before, (1, 1), thread)
    change_list(since, {bob: {}}, (0, 0))
    verify("ignore without a room event", [root], (0, 0), {})

    request(hs, "POST", api + "/pushers/set", {
        "kind": "http", "app_id": "test.ignore", "pushkey": "alice-key", "lang": "en",
        "app_display_name": "Test", "device_display_name": "Phone",
        "data": {"url": f"http://127.0.0.1:{port}/_matrix/push/v1/notify"},
    }, a)
    hidden = send(b, "another mention", mention=True)
    topic_id = request(hs, "PUT", path + "/state/m.room.topic/", topic, b)["event_id"]
    if not isinstance(topic_id, str) or not topic_id or topic_id in sent:
        raise AssertionError("invalid or repeated event ID for topic")
    sent.add(topic_id)
    probe = send(c, "visible message")
    badge(probe, carol, 1)
    since = verify("while ignored", [root, probe], (1, 0), {}, topic_id)

    change_list(since, {}, (5, 3))
    visible = before + [hidden, probe]
    verify("unignore without a room event", visible, (4, 3), thread, topic_id)
    last = send(b, "visible again")
    badge(last, bob, 6)
    verify("after unignore", visible + [last], (5, 3), thread, topic_id)
    with arrived:
        check(hidden not in pushed, "Bob's ignored mention never reached Alice's gateway")
        check(topic_id not in pushed, "Bob's ignored topic never reached Alice's gateway")


if __name__ == "__main__":
    run_lab([], scenario, federation_extra='disabled = true\nallowed_internal_ranges = ["127.0.0.0/8"]\n',
            extra_config='[push]\nbadge = "messages"\n')
