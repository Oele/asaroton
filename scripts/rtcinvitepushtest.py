#!/usr/bin/env python3
"""A call invitation rings (MSC4075, unstable names): `.org.matrix.msc4075.rule.rtc.invite_for_me`
and `.org.matrix.msc4075.rule.rtc.invite_for_room` push an `org.matrix.msc4075.rtc.notification`
with the sound `ring`, in an unencrypted room where no other default rule would. One that mentions
a user rings that user only; one that mentions the room rings everyone, but only from a sender
who may notify the room. A user whose push rules were stored before these rules existed gets them
too, in their default place, and keeps the rules they changed. The rules' tweaks reach the gateway,
also for a device that takes only the event ID, and a ring goes at high priority.

The lab: Bob, Carol and Dave have HTTP pushers pointed at a gateway the test runs.

Needs what scripts/fedlab.py needs. Takes about fifteen seconds.

Usage: scripts/rtcinvitepushtest.py [--keep]
"""
import json, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fedlab import check, free_port, query, run_lab, wait_for

INVITE = "org.matrix.msc4075.rtc.notification"
FOR_ME = ".org.matrix.msc4075.rule.rtc.invite_for_me"
FOR_ROOM = ".org.matrix.msc4075.rule.rtc.invite_for_room"
pushes = []  # (event_id, pushkey, tweaks, prio)


class Gateway(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        n = body.get("notification", {})
        for d in n.get("devices", []):
            if n.get("event_id"):
                pushes.append((n["event_id"], d.get("pushkey"), d.get("tweaks", {}), n.get("prio", "high")))
        data = json.dumps({"rejected": []}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


PORT = free_port()
threading.Thread(target=ThreadingHTTPServer(("127.0.0.1", PORT), Gateway).serve_forever, daemon=True).start()


def pushed(event_id, key):
    return [t for e, k, t, _ in pushes if e == event_id and k == key]


def prio(event_id, key):
    return [p for e, k, _, p in pushes if e == event_id and k == key]


def run(hs, _peers):
    q = urllib.parse.quote
    alice, a = hs.register("alice")
    users = {name: hs.register(name) for name in ("bob", "carol", "dave")}
    for name, (_, token) in users.items():
        st, r = hs.req("POST", "/_matrix/client/v3/pushers/set", {
            "app_id": "test.calls", "pushkey": f"key-of-{name}", "kind": "http", "app_display_name": "Test",
            "device_display_name": "Device", "lang": "en",
            # Carol's device takes only the event ID, as Element X's do: the tweaks still come.
            "data": {"url": f"http://127.0.0.1:{PORT}/_matrix/push/v1/notify",
                     **({"format": "event_id_only"} if name == "carol" else {})},
        }, token)
        assert st == 200, r
    bob, b = users["bob"]
    carol, c = users["carol"]
    dave, d = users["dave"]

    # The rules are in the defaults, each before the mention rule of its kind.
    st, rules = hs.req("GET", "/_matrix/client/v3/pushrules/", None, b)
    ids = [r["rule_id"] for r in rules["global"]["override"]]
    check(FOR_ME in ids and ids.index(FOR_ME) + 1 == ids.index(".m.rule.is_user_mention"),
          "the user rule comes right before .m.rule.is_user_mention")
    check(FOR_ROOM in ids and ids.index(FOR_ROOM) + 1 == ids.index(".m.rule.is_room_mention"),
          "the room rule comes right before .m.rule.is_room_mention")

    # Dave's rules were stored before the call-invitation rules existed: he switched one off,
    # and the stored copy lacks the new ones. A restart clears what the server remembers.
    st, r = hs.req("PUT", "/_matrix/client/v3/pushrules/global/override/.m.rule.suppress_notices/enabled", {"enabled": False}, d)
    assert st == 200, r
    def stored_rules():
        return json.loads(query(f"SELECT ruleset FROM push_rules WHERE user_id = '{dave}'")[0][0])

    ruleset = stored_rules()
    ruleset["override"] = [r for r in ruleset["override"] if not r["rule_id"].startswith(".org.matrix.msc4075.")]
    text = json.dumps(ruleset).replace("'", "''")
    query(f"UPDATE push_rules SET ruleset = '{text}' WHERE user_id = '{dave}'")
    stored = json.dumps(stored_rules()["override"])
    assert FOR_ME not in stored, "the stored copy should lack the new rules"
    hs.stop()
    hs.start()
    st, rules = hs.req("GET", "/_matrix/client/v3/pushrules/", None, d)
    over = rules["global"]["override"]
    ids = [r["rule_id"] for r in over]
    check(FOR_ME in ids and ids.index(FOR_ME) + 1 == ids.index(".m.rule.is_user_mention")
          and FOR_ROOM in ids and ids.index(FOR_ROOM) + 1 == ids.index(".m.rule.is_room_mention"),
          "rules stored before them gain both, in their default place")
    suppress = next(r for r in over if r["rule_id"] == ".m.rule.suppress_notices")
    check(suppress["enabled"] is False, "and keep the rule the user switched off")

    st, r = hs.req("POST", "/_matrix/client/v3/createRoom", {"preset": "private_chat", "name": "Kiln calls", "invite": [bob, carol, dave]}, a)
    assert st == 200, r
    room = r["room_id"]
    for _, token in users.values():
        st, r = hs.req("POST", f"/_matrix/client/v3/join/{q(room)}", {}, token)
        assert st == 200, r

    def invite(token, txn, mentions):
        st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/{INVITE}/{txn}", {
            "m.mentions": mentions, "notification_type": "ring",
            "sender_ts": int(time.time() * 1000), "lifetime": 30000,
        }, token)
        assert st == 200, r
        return r["event_id"]

    # An invitation for Bob rings Bob, and nobody else.
    e1 = invite(a, "i1", {"user_ids": [bob]})
    check(wait_for(lambda: pushed(e1, "key-of-bob"), 5, 0.1), "an invitation that mentions Bob is pushed to Bob")
    tweaks = (pushed(e1, "key-of-bob") or [{}])[0]
    check(tweaks.get("sound") == "ring", f"with the sound ring ({tweaks})")
    check(prio(e1, "key-of-bob") == ["high"], f"at high priority ({prio(e1, 'key-of-bob')})")
    time.sleep(1)
    check(not pushed(e1, "key-of-carol"), "and not to Carol, whom it does not mention")

    # An invitation for the room rings everyone, from Alice, who may notify the room.
    e2 = invite(a, "i2", {"room": True})
    check(wait_for(lambda: pushed(e2, "key-of-bob") and pushed(e2, "key-of-carol") and pushed(e2, "key-of-dave"), 5, 0.1),
          "an invitation that mentions the room is pushed to every member")
    check(all(t.get("sound") == "ring" for t in pushed(e2, "key-of-carol") + pushed(e2, "key-of-dave")),
          "with the sound ring, also for the user whose rules were stored before")
    check(pushed(e2, "key-of-carol") and pushed(e2, "key-of-carol")[0].get("sound") == "ring",
          "and for a device that takes only the event ID")

    # An ordinary message in a room of four sets no sound: it is pushed at low priority.
    st, r = hs.req("PUT", f"/_matrix/client/v3/rooms/{q(room)}/send/m.room.message/m1", {"msgtype": "m.text", "body": "kiln at nine"}, a)
    m1 = r["event_id"]
    check(wait_for(lambda: pushed(m1, "key-of-bob"), 5, 0.1) and prio(m1, "key-of-bob") == ["low"]
          and "sound" not in pushed(m1, "key-of-bob")[0], f"an ordinary message: no sound, low priority ({pushed(m1, 'key-of-bob')}, {prio(m1, 'key-of-bob')})")

    # Carol may not notify the room (power level 0 of the 50 it takes): hers rings nobody.
    e3 = invite(c, "i3", {"room": True})
    time.sleep(1.5)
    check(not pushed(e3, "key-of-bob") and not pushed(e3, "key-of-dave"),
          "an invitation for the room from someone who may not notify it rings nobody")


if __name__ == "__main__":
    run_lab(["mock"], run, federation_extra='allowed_internal_ranges = ["127.0.0.0/8"]\n')
